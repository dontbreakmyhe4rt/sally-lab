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
 *  draft:{surveyId:userId}  HASH  _status       IN_PROGRESS | SUBMITTING | SUBMITTED
 *                                 _deadline     hạn nộp (epoch milli), chép từ document lúc dựng bản nháp
 *                                 s:{qid}       seq đang lưu
 *                                 v:{qid}       giá trị (JSON)
 *                                 t:{qid}       thời điểm (epoch milli)
 *  answers:stream           STREAM  rid, qid, seq, v, t    (consumer đọc, ghi MongoDB theo lô)
 * </pre>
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
    /** Bài đang nộp hoặc đã nộp. */
    static final long LOCKED = -2;
    /** Đã quá hạn nộp + grace. */
    static final long EXPIRED = -3;

    static final String IN_PROGRESS = "IN_PROGRESS";
    static final String SUBMITTING = "SUBMITTING";
    static final String SUBMITTED = "SUBMITTED";

    private static final String STATUS = "_status";

    /**
     * KEYS: draft, stream. ARGV: qid, seq, valueJson, atMillis, responseId, ttlSeconds, cutoffMillis.
     * Hạn nộp ({@code _deadline}) được kiểm tra NGAY TRONG script, cùng lúc với trạng thái và seq: không có khoảng hở.
     * cutoff = giờ server − grace, do ứng dụng truyền vào (cùng đồng hồ với điều kiện ở chế độ direct).
     */
    private static final RedisScript<Long> SAVE = RedisScript.of("""
            local status = redis.call('HGET', KEYS[1], '_status')
            if not status then return -1 end
            if status ~= 'IN_PROGRESS' then return -2 end
            local deadline = tonumber(redis.call('HGET', KEYS[1], '_deadline') or '0')
            if deadline < tonumber(ARGV[7]) then return -3 end
            local current = tonumber(redis.call('HGET', KEYS[1], 's:' .. ARGV[1]) or '0')
            if current >= tonumber(ARGV[2]) then return current end
            redis.call('HSET', KEYS[1], 's:' .. ARGV[1], ARGV[2], 'v:' .. ARGV[1], ARGV[3], 't:' .. ARGV[1], ARGV[4])
            redis.call('EXPIRE', KEYS[1], ARGV[6])
            redis.call('XADD', KEYS[2], '*', 'rid', ARGV[5], 'qid', ARGV[1], 'seq', ARGV[2], 'v', ARGV[3], 't', ARGV[4])
            return 0
            """, Long.class);

    /** Dựng bản nháp chỉ khi chưa có. KEYS: draft. ARGV: ttlSeconds, status, rồi từng cặp field, value. */
    private static final RedisScript<Long> REHYDRATE = RedisScript.of("""
            if redis.call('EXISTS', KEYS[1]) == 1 then return 0 end
            redis.call('HSET', KEYS[1], '_status', ARGV[2])
            for i = 3, #ARGV, 2 do
              redis.call('HSET', KEYS[1], ARGV[i], ARGV[i + 1])
            end
            redis.call('EXPIRE', KEYS[1], ARGV[1])
            return 1
            """, Long.class);

    /** Khóa bản nháp để nộp. Trả về -1 không có bản nháp, 2 đã nộp, 1 đã khóa. */
    private static final RedisScript<Long> FREEZE = RedisScript.of("""
            local status = redis.call('HGET', KEYS[1], '_status')
            if not status then return -1 end
            if status == 'SUBMITTED' then return 2 end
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
                        String.valueOf(update.at().toEpochMilli()), update.responseId(), ttlSeconds(),
                        String.valueOf(cutoff.toEpochMilli())))
                .next();
    }

    /** Dựng bản nháp từ document MongoDB, nếu Redis chưa có. */
    Mono<Void> rehydrate(SurveyResponse response) {
        List<String> args = new ArrayList<>();
        args.add(ttlSeconds());
        args.add(response.status() == ResponseStatus.SUBMITTED ? SUBMITTED : IN_PROGRESS);
        args.add("_deadline");
        args.add(String.valueOf(response.deadline() == null ? 0 : response.deadline().toEpochMilli()));
        response.answersOrEmpty().forEach((qid, answer) -> {
            args.add("s:" + qid);
            args.add(String.valueOf(answer.seq()));
            args.add("v:" + qid);
            args.add(toJson(answer.value()));
            args.add("t:" + qid);
            args.add(String.valueOf(answer.at() == null ? 0 : answer.at().toEpochMilli()));
        });
        return redis.execute(REHYDRATE, List.of(key(response.id())), args).then();
    }

    /** @return -1 không có bản nháp, 1 đã khóa để nộp, 2 đã nộp từ trước */
    Mono<Long> freeze(String responseId) {
        return redis.execute(FREEZE, List.of(key(responseId)), List.of()).next();
    }

    Mono<Void> unfreeze(String responseId) {
        return redis.execute(UNFREEZE, List.of(key(responseId)), List.of()).then();
    }

    Mono<Void> markSubmitted(String responseId) {
        return redis.<String, String>opsForHash().put(key(responseId), STATUS, SUBMITTED).then();
    }

    /** Mọi câu trả lời đang có trong bản nháp (có thể MongoDB chưa có). */
    Mono<List<AnswerUpdate>> answers(String responseId) {
        return redis.<String, String>opsForHash().entries(key(responseId))
                .collectMap(Map.Entry::getKey, Map.Entry::getValue)
                .map(fields -> {
                    List<AnswerUpdate> updates = new ArrayList<>();
                    fields.forEach((field, seq) -> {
                        if (!field.startsWith("s:")) {
                            return;
                        }
                        String qid = field.substring(2);
                        String value = fields.get("v:" + qid);
                        String at = fields.get("t:" + qid);
                        if (value != null && at != null) {
                            updates.add(new AnswerUpdate(responseId, qid, fromJson(value), Long.parseLong(seq),
                                    Instant.ofEpochMilli(Long.parseLong(at))));
                        }
                    });
                    return updates;
                });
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

    private String ttlSeconds() {
        return String.valueOf(props.draftTtl().toSeconds());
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
