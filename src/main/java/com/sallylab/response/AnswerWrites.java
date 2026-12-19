package com.sallylab.response;

import org.springframework.data.mongodb.core.BulkOperations.BulkMode;
import org.springframework.data.mongodb.core.ReactiveBulkOperations;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

import java.time.Instant;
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
 * <h2>Hạn nộp</h2>
 * Câu đến THẲNG từ client (autosave chế độ direct, bản sao lúc nộp) có thêm điều kiện {@code deadline > cutoff}, với
 * cutoff = bây giờ − grace: hết giờ thì không ghi được. Câu đã được Redis nhận (bản nháp, stream) thì KHÔNG có điều kiện
 * này: script Lua đã kiểm tra hạn nộp lúc nhận, còn consumer có thể ghi xuống muộn hơn nhiều.
 */
@Component
public class AnswerWrites {

    private final ReactiveMongoTemplate mongo;

    public AnswerWrites(ReactiveMongoTemplate mongo) {
        this.mongo = mongo;
    }

    /** Ghi một câu từ client. Trả về true nếu ghi được (bài còn IN_PROGRESS, chưa quá hạn nộp và seq mới hơn). */
    Mono<Boolean> applyOne(AnswerUpdate update, Instant cutoff) {
        return mongo.updateFirst(beforeDeadline(newerOnly(update), cutoff), set(update), SurveyResponse.class)
                .map(result -> result.getMatchedCount() == 1);
    }

    /** Ghi các câu đã được Redis nhận (consumer, bản nháp lúc nộp): không xét hạn nộp. */
    Mono<Integer> applyAll(Collection<AnswerUpdate> accepted) {
        return applyAll(accepted, List.of(), null);
    }

    /**
     * Ghi cả lô bằng một bulkWrite không theo thứ tự. Trong lô, cùng một câu của cùng một người chỉ giữ lần có seq lớn
     * nhất: người dùng đổi ý 5 lần trong lúc chờ thì chỉ tốn một lệnh ghi.
     *
     * <p>Hai nhóm gộp RIÊNG: nếu gộp chung, câu của client (seq lớn hơn nhưng đã quá hạn, không ghi được) sẽ thay chỗ câu
     * trong bản nháp (đã được nhận trước giờ) và làm mất nó. Để riêng thì cả hai lệnh cùng nằm trong lô; nhờ điều kiện seq,
     * thứ tự chạy không quan trọng.
     *
     * @param accepted   câu đã được Redis nhận: không xét hạn nộp
     * @param fromClient câu đến thẳng từ client: chỉ ghi khi {@code deadline > cutoff}
     * @return số lệnh thực sự gửi xuống MongoDB (sau khi gộp)
     */
    Mono<Integer> applyAll(Collection<AnswerUpdate> accepted, Collection<AnswerUpdate> fromClient, Instant cutoff) {
        Collection<AnswerUpdate> trusted = latestOnly(accepted);
        Collection<AnswerUpdate> untrusted = latestOnly(fromClient);
        if (trusted.isEmpty() && untrusted.isEmpty()) {
            return Mono.just(0);
        }
        ReactiveBulkOperations bulk = mongo.bulkOps(BulkMode.UNORDERED, SurveyResponse.class);
        trusted.forEach(update -> bulk.updateOne(newerOnly(update), set(update)));
        untrusted.forEach(update -> bulk.updateOne(beforeDeadline(newerOnly(update), cutoff), set(update)));
        return bulk.execute().thenReturn(trusted.size() + untrusted.size());
    }

    private static Collection<AnswerUpdate> latestOnly(Collection<AnswerUpdate> updates) {
        Map<String, AnswerUpdate> latest = new LinkedHashMap<>();
        for (AnswerUpdate update : updates) {
            latest.merge(update.responseId() + "|" + update.questionId(), update,
                    (a, b) -> a.seq() >= b.seq() ? a : b);
        }
        return latest.values();
    }

    private static Query beforeDeadline(Query query, Instant cutoff) {
        return query.addCriteria(where("deadline").gt(cutoff));
    }

    /** Chỉ khớp khi bài còn IN_PROGRESS và câu này chưa có, hoặc có nhưng seq nhỏ hơn. */
    private static Query newerOnly(AnswerUpdate update) {
        // questionId đã được đối chiếu với định nghĩa khảo sát (chỉ chứa ký tự an toàn) nên ghép vào đường dẫn được.
        String path = "answers." + update.questionId();
        return new Query(where("_id").is(update.responseId())
                .and("status").is(ResponseStatus.IN_PROGRESS)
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
