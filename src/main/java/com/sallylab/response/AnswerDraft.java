package com.sallylab.response;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sallylab.config.AutosaveProperties;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Bản nháp bài làm trên Redis, dùng ở chế độ autosave {@code buffered}.
 *
 * <h2>Vì sao cần bản nháp, không chỉ đẩy vào stream</h2>
 * Lưu vào stream xong là trả lời người dùng, nhưng MongoDB vài chục mili giây sau mới có câu đó. Trong lúc ấy:
 * <ul>
 *   <li>Người dùng tải lại trang phải thấy câu vừa chọn: đọc bài làm = MongoDB GỘP với bản nháp (read-your-writes).</li>
 *   <li>Phải từ chối request cũ đến muộn và request sau khi đã nộp NGAY, không cần hỏi MongoDB: bản nháp giữ seq của
 *       từng câu và trạng thái bài.</li>
 * </ul>
 *
 * <h2>Dữ liệu</h2>
 * <pre>
 *  draft:{surveyId:userId}  HASH  _status       IN_PROGRESS | SUBMITTING
 *                                 _deadline     hạn nộp (epoch milli), chép từ document lúc dựng bản nháp
 *                                 a:{qid}       "seq|thời điểm (epoch milli)|giá trị JSON"
 *  answers:stream           STREAM  rid, qid, seq, v, t    (consumer đọc, ghi MongoDB theo lô)
 * </pre>
 *
 * <h2>Dung lượng</h2>
 * <ul>
 *   <li><b>Một trường cho mỗi câu</b> (không tách seq, giá trị, thời điểm thành 3 trường): bài 50 câu là 52 trường, dưới
 *       ngưỡng {@code hash-max-listpack-entries} (128) nên Redis giữ dạng listpack gọn, khoảng 3KB thay vì ~10KB.
 *       Giá trị JSON có thể chứa {@code |}: chỉ tách ở hai dấu đầu tiên.</li>
 *   <li><b>Sống theo hạn nộp</b>, không theo một TTL cố định: hết hạn lúc {@code max(deadline, bây giờ)} +
 *       {@code draft-keep-after-deadline}, đặt một lần khi dựng.</li>
 *   <li><b>Xóa ngay khi nộp xong</b> ({@link #delete}). Bộ nhớ chỉ tỉ lệ với số người ĐANG làm bài. Bài đã nộp không
 *       bao giờ được dựng lại bản nháp, nên lần lưu đến muộn đọc MongoDB, thấy SUBMITTED và bị từ chối.</li>
 * </ul>
 * Không bật eviction ({@code maxmemory-policy}) cho dữ liệu này: đây là câu trả lời chưa bền, không phải cache.
 *
 * <p>Kiểm tra trạng thái, hạn nộp, seq, ghi bản nháp và XADD nằm trong MỘT script Lua: Redis chạy script nguyên khối,
 * không có request nào chen vào giữa "kiểm tra" và "ghi". Lưu ý khi chạy Redis Cluster: script chỉ được đụng key cùng
 * một slot, phải đặt hash tag hoặc chia stream theo slot. Lab dùng một Redis nên không làm.
 */
@Component
public class AnswerDraft {

    /** Kết quả của {@link #save}: đã lưu. Số dương: request cũ, đó là seq đang lưu. */
    static final long SAVED = 0;
    /** Không có bản nháp: chưa bắt đầu làm, hoặc bản nháp đã hết hạn hay Redis mất dữ liệu (dựng lại từ MongoDB). */
    static final long NO_DRAFT = -1;
    /** Bài đang nộp. */
    static final long LOCKED = -2;
    /** Đã quá hạn nộp + grace. */
    static final long EXPIRED = -3;

    static final String IN_PROGRESS = "IN_PROGRESS";
    static final String SUBMITTING = "SUBMITTING";

    /**
     * KEYS: draft, stream. ARGV: qid, seq, valueJson, atMillis, responseId, cutoffMillis.
     * Hạn nộp ({@code _deadline}) được kiểm tra NGAY TRONG script, cùng lúc với trạng thái và seq: không có khoảng hở.
     * cutoff = giờ server − grace, do ứng dụng truyền vào (cùng đồng hồ với điều kiện ở chế độ direct).
     * Không đặt lại TTL: hạn nộp không đổi nên thời điểm hết hạn đã đặt một lần lúc dựng bản nháp.
     */
    private static final RedisScript<Long> SAVE = RedisScript.of("""
            local status = redis.call('HGET', KEYS[1], '_status')
            if not status then return -1 end
            if status ~= 'IN_PROGRESS' then return -2 end
            local deadline = tonumber(redis.call('HGET', KEYS[1], '_deadline') or '0')
            if deadline < tonumber(ARGV[6]) then return -3 end
            local packed = redis.call('HGET', KEYS[1], 'a:' .. ARGV[1])
            local current = 0
            if packed then current = tonumber(string.match(packed, '^(%d+)|')) or 0 end
            if current >= tonumber(ARGV[2]) then return current end
            redis.call('HSET', KEYS[1], 'a:' .. ARGV[1], ARGV[2] .. '|' .. ARGV[4] .. '|' .. ARGV[3])
            redis.call('XADD', KEYS[2], '*', 'rid', ARGV[5], 'qid', ARGV[1], 'seq', ARGV[2], 'v', ARGV[3], 't', ARGV[4])
            return 0
            """, Long.class);

    /**
     * Dựng bản nháp chỉ khi chưa có. KEYS: draft. ARGV: expireAtMillis, rồi từng cặp field, value. Một lệnh HSET cho
     * mọi trường.
     */
    private static final RedisScript<Long> REHYDRATE = RedisScript.of("""
            if redis.call('EXISTS', KEYS[1]) == 1 then return 0 end
            redis.call('HSET', KEYS[1], unpack(ARGV, 2))
            redis.call('PEXPIREAT', KEYS[1], ARGV[1])
            return 1
            """, Long.class);

    /** Khóa bản nháp để nộp: từ đây mọi lần lưu câu bị từ chối. Trả về -1 không có bản nháp, 1 đã khóa. */
    private static final RedisScript<Long> FREEZE = RedisScript.of("""
            local status = redis.call('HGET', KEYS[1], '_status')
            if not status then return -1 end
            redis.call('HSET', KEYS[1], '_status', 'SUBMITTING')
            return 1
            """, Long.class);

    /** Nộp không thành (thiếu câu bắt buộc, MongoDB lỗi): mở khóa để người dùng sửa tiếp. */
    private static final RedisScript<Long> UNFREEZE = RedisScript.of("""
            if redis.call('HGET', KEYS[1], '_status') == 'SUBMITTING' then
              redis.call('HSET', KEYS[1], '_status', 'IN_PROGRESS')
              return 1
            end
            return 0
            """, Long.class);

    private final ReactiveStringRedisTemplate redis;
    private final ObjectMapper json;
    private final AutosaveProperties props;

    public AnswerDraft(ReactiveStringRedisTemplate redis, ObjectMapper json, AutosaveProperties props) {
        this.redis = redis;
        this.json = json;
        this.props = props;
    }

    /**
     * @param cutoff giờ server − grace: bài có hạn nộp trước mốc này thì không nhận nữa
     * @return {@link #SAVED}, {@link #NO_DRAFT}, {@link #LOCKED}, {@link #EXPIRED}, hoặc số dương là seq đang lưu
     *         (request cũ)
     */
    Mono<Long> save(AnswerUpdate update, Instant cutoff) {
        return redis.execute(SAVE, List.of(key(update.responseId()), props.stream()), List.of(
                        update.questionId(), String.valueOf(update.seq()), toJson(update.value()),
                        String.valueOf(update.at().toEpochMilli()), update.responseId(),
                        String.valueOf(cutoff.toEpochMilli())))
                .next();
    }

    /**
     * Dựng bản nháp từ document MongoDB, nếu Redis chưa có. Bài đã nộp thì KHÔNG dựng (không tốn bộ nhớ cho bài đã
     * xong): người gọi tự xử lý trạng thái SUBMITTED.
     */
    Mono<Void> rehydrate(SurveyResponse response) {
        if (response.status() == ResponseStatus.SUBMITTED) {
            return Mono.empty();
        }
        long deadline = response.deadline() == null ? 0 : response.deadline().toEpochMilli();
        long expireAt = Math.max(deadline, System.currentTimeMillis()) + props.draftKeepAfterDeadline().toMillis();
        List<String> args = new ArrayList<>();
        args.add(String.valueOf(expireAt));
        args.add("_status");
        args.add(IN_PROGRESS);
        args.add("_deadline");
        args.add(String.valueOf(deadline));
        response.answersOrEmpty().forEach((qid, answer) -> {
            args.add("a:" + qid);
            args.add(pack(answer.seq(), answer.at() == null ? 0 : answer.at().toEpochMilli(), toJson(answer.value())));
        });
        return redis.execute(REHYDRATE, List.of(key(response.id())), args).then();
    }

    /** @return -1 không có bản nháp, 1 đã khóa để nộp */
    Mono<Long> freeze(String responseId) {
        return redis.execute(FREEZE, List.of(key(responseId)), List.of()).next();
    }

    Mono<Void> unfreeze(String responseId) {
        return redis.execute(UNFREEZE, List.of(key(responseId)), List.of()).then();
    }

    /** Nộp xong: bỏ bản nháp, giải phóng bộ nhớ ngay. */
    Mono<Void> delete(String responseId) {
        return redis.delete(key(responseId)).then();
    }

    /** Mọi câu trả lời đang có trong bản nháp (có thể MongoDB chưa có). */
    Mono<List<AnswerUpdate>> answers(String responseId) {
        return redis.<String, String>opsForHash().entries(key(responseId))
                .filter(field -> field.getKey().startsWith("a:"))
                .map(field -> unpack(responseId, field.getKey().substring(2), field.getValue()))
                .collectList();
    }

    private static String pack(long seq, long atMillis, String valueJson) {
        return seq + "|" + atMillis + "|" + valueJson;
    }

    /** Tách "seq|thời điểm|JSON" ở HAI dấu | đầu tiên: phần JSON có thể chứa |. */
    private AnswerUpdate unpack(String responseId, String questionId, String packed) {
        String[] parts = packed.split("\\|", 3);
        if (parts.length != 3) {
            throw new IllegalArgumentException("Câu trả lời trong bản nháp hỏng: " + packed);
        }
        return new AnswerUpdate(responseId, questionId, fromJson(parts[2]), Long.parseLong(parts[0]),
                Instant.ofEpochMilli(Long.parseLong(parts[1])));
    }

    /** Bài làm đọc từ MongoDB, gộp thêm các câu trong bản nháp mới hơn (MongoDB chưa kịp có). */
    Mono<SurveyResponse> merge(SurveyResponse fromMongo) {
        return answers(fromMongo.id()).map(drafts -> {
            if (drafts.isEmpty()) {
                return fromMongo;
            }
            Map<String, SurveyResponse.Answer> merged = new HashMap<>(fromMongo.answersOrEmpty());
            for (AnswerUpdate draft : drafts) {
                SurveyResponse.Answer saved = merged.get(draft.questionId());
                if (saved == null || saved.seq() < draft.seq()) {
                    merged.put(draft.questionId(), new SurveyResponse.Answer(draft.value(), draft.seq(), draft.at()));
                }
            }
            return new SurveyResponse(fromMongo.id(), fromMongo.surveyId(), fromMongo.userId(), fromMongo.status(),
                    merged, fromMongo.startedAt(), fromMongo.updatedAt(), fromMongo.submittedAt(), fromMongo.deadline());
        });
    }

    static String key(String responseId) {
        return "draft:" + responseId;
    }

    String toJson(Object value) {
        try {
            return json.writeValueAsString(value);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException(e);
        }
    }

    Object fromJson(String value) {
        try {
            return json.readValue(value, Object.class);
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException("Giá trị câu trả lời hỏng: " + value, e);
        }
    }
}
