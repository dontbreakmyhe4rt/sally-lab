package com.sallylab.response;

import com.sallylab.config.ExamProperties;
import org.springframework.data.mongodb.core.BulkOperations.BulkMode;
import org.springframework.data.mongodb.core.FindAndModifyOptions;
import org.springframework.data.mongodb.core.ReactiveBulkOperations;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.springframework.data.mongodb.core.query.Criteria.where;

/**
 * Ghi câu trả lời vào MongoDB: một câu (chế độ direct) hoặc cả lô bằng MỘT bulkWrite (chế độ buffered).
 *
 * <h2>Điều kiện seq làm cho các lần ghi GIAO HOÁN được</h2>
 * Mỗi lần ghi chỉ có tác dụng khi seq mới lớn hơn seq đang lưu. Vì vậy:
 * <ul>
 *   <li>Các lệnh trong lô chạy theo thứ tự nào cũng ra cùng kết quả: dùng được bulkWrite KHÔNG theo thứ tự
 *       ({@code ordered:false}), server xử lý song song, một lệnh lỗi không chặn các lệnh khác.</li>
 *   <li>Ghi lại một lô đã ghi (consumer chết trước khi xác nhận, nhận lại bản ghi) không làm sai dữ liệu: idempotent.</li>
 * </ul>
 *
 * <h2>Mọi kiểm tra nằm trong câu update</h2>
 * Mỗi lệnh ghi một câu chỉ khớp khi: bài còn {@code IN_PROGRESS}, seq mới hơn, và {@code deadline > at − grace}, với
 * {@code at} là giờ server lúc NHẬN request (không phải lúc ghi). Vì vậy consumer ghi muộn bao lâu cũng đúng: câu nhận
 * trong giờ thì được ghi, câu nhận sau giờ hay sau khi nộp thì bị bỏ. Không cần bản nháp trên Redis để kiểm tra trước.
 *
 * <p>Trường hợp biên chấp nhận: trong một lô, cùng một câu chỉ giữ lần có seq lớn nhất. Nếu lần đó đến SAU giờ (bị bỏ)
 * mà lần trước đến trong giờ, lần trước cũng không được ghi. Chỉ xảy ra khi client vẫn gửi lưu sau khi giao diện đã khóa
 * và không tự nộp; khi tự nộp, bản sao của client đã mang câu đó.
 *
 * <h2>Nộp bài: so trong bộ nhớ, ghi một lệnh</h2>
 * {@link #newerThan} so bản sao của client với document đã đọc; {@link #submit} ghi phần
 * chênh lệch VÀ đổi trạng thái trong MỘT {@code findAndModify}. Không biến mỗi câu trong bản sao thành một lệnh ghi:
 * lúc hết giờ cả ca nộp cùng lúc, 10.000 bài × 50 câu sẽ là nửa triệu lệnh gần như đều vô ích.
 */
@Component
public class AnswerWrites {

    private final ReactiveMongoTemplate mongo;
    private final Duration grace;

    public AnswerWrites(ReactiveMongoTemplate mongo, ExamProperties exam) {
        this.mongo = mongo;
        this.grace = exam.grace();
    }

    /** Ghi một câu (chế độ direct). Trả về true nếu ghi được (bài còn IN_PROGRESS, chưa quá hạn nộp và seq mới hơn). */
    Mono<Boolean> applyOne(AnswerUpdate update) {
        return mongo.updateFirst(guarded(update), set(update), SurveyResponse.class)
                .map(result -> result.getMatchedCount() == 1);
    }

    /**
     * Consumer ghi cả lô bằng một bulkWrite không theo thứ tự. Trong lô, cùng một câu của cùng một người chỉ giữ lần có
     * seq lớn nhất: người dùng đổi ý 5 lần trong lúc chờ thì chỉ tốn một lệnh ghi.
     *
     * @return số lệnh thực sự gửi xuống MongoDB (sau khi gộp)
     */
    Mono<Integer> applyAll(Collection<AnswerUpdate> accepted) {
        Collection<AnswerUpdate> latest = latestOnly(accepted);
        if (latest.isEmpty()) {
            return Mono.just(0);
        }
        ReactiveBulkOperations bulk = mongo.bulkOps(BulkMode.UNORDERED, SurveyResponse.class);
        latest.forEach(update -> bulk.updateOne(guarded(update), set(update)));
        return bulk.execute().thenReturn(latest.size());
    }

    /**
     * Những câu trong {@code candidates} MỚI HƠN document đã đọc (chưa có, hoặc seq lớn hơn); mỗi câu giữ seq lớn nhất.
     * So trong bộ nhớ, không tốn lệnh nào. Bình thường hàng đợi đã ghi đủ và bản sao của client trùng với server: rỗng.
     */
    static List<AnswerUpdate> newerThan(SurveyResponse current, Collection<AnswerUpdate> candidates) {
        Map<String, SurveyResponse.Answer> saved = current.answersOrEmpty();
        return latestOnly(candidates).stream()
                .filter(update -> {
                    SurveyResponse.Answer answer = saved.get(update.questionId());
                    return answer == null || answer.seq() < update.seq();
                })
                .toList();
    }

    /**
     * Ghi các câu còn thiếu VÀ đổi sang SUBMITTED trong MỘT lệnh {@code findAndModify}. Điều kiện: bài còn IN_PROGRESS
     * và, với mỗi câu được ghi, seq trên MongoDB vẫn nhỏ hơn (chưa có ai ghi bản mới hơn từ lúc đọc).
     *
     * @return bài đã nộp; RỖNG nếu điều kiện không khớp (document đổi giữa lúc đọc và lúc ghi): người gọi đọc lại và
     *         tính lại
     */
    Mono<SurveyResponse> submit(String responseId, Collection<AnswerUpdate> missing, Instant now) {
        Criteria criteria = where("_id").is(responseId).and("status").is(ResponseStatus.IN_PROGRESS);
        Update update = new Update()
                .set("status", ResponseStatus.SUBMITTED)
                .set("submittedAt", now)
                .set("updatedAt", now);
        List<Criteria> seqGuards = new ArrayList<>();
        for (AnswerUpdate answer : missing) {
            String path = "answers." + answer.questionId();
            seqGuards.add(new Criteria().orOperator(where(path + ".seq").exists(false),
                    where(path + ".seq").lt(answer.seq())));
            update.set(path + ".value", answer.value())
                    .set(path + ".seq", answer.seq())
                    .set(path + ".at", answer.at());
        }
        if (!seqGuards.isEmpty()) {
            criteria = criteria.andOperator(seqGuards.toArray(Criteria[]::new));
        }
        return mongo.findAndModify(new Query(criteria), update, FindAndModifyOptions.options().returnNew(true),
                SurveyResponse.class);
    }

    private static Collection<AnswerUpdate> latestOnly(Collection<AnswerUpdate> updates) {
        Map<String, AnswerUpdate> latest = new LinkedHashMap<>();
        for (AnswerUpdate update : updates) {
            latest.merge(update.responseId() + "|" + update.questionId(), update,
                    (a, b) -> a.seq() >= b.seq() ? a : b);
        }
        return latest.values();
    }

    /**
     * Chỉ khớp khi bài còn IN_PROGRESS, câu được nhận trước hạn nộp + grace, và câu này chưa có hoặc có nhưng seq nhỏ hơn.
     */
    private Query guarded(AnswerUpdate update) {
        // questionId đã được đối chiếu với định nghĩa khảo sát (chỉ chứa ký tự an toàn) nên ghép vào đường dẫn được.
        String path = "answers." + update.questionId();
        return new Query(where("_id").is(update.responseId())
                .and("status").is(ResponseStatus.IN_PROGRESS)
                .and("deadline").gt(update.at().minus(grace))
                .orOperator(where(path + ".seq").exists(false), where(path + ".seq").lt(update.seq())));
    }

    /** Chỉ ghi đúng trường của câu đó, không ghi lại cả document. */
    private static Update set(AnswerUpdate update) {
        String path = "answers." + update.questionId();
        return new Update()
                .set(path + ".value", update.value())
                .set(path + ".seq", update.seq())
                .set(path + ".at", update.at())
                .set("updatedAt", update.at());
    }
}
