package com.sallylab.response;

import org.springframework.data.mongodb.core.BulkOperations.BulkMode;
import org.springframework.data.mongodb.core.ReactiveBulkOperations;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

import java.util.Collection;
import java.util.LinkedHashMap;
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
 */
@Component
public class AnswerWrites {

    private final ReactiveMongoTemplate mongo;

    public AnswerWrites(ReactiveMongoTemplate mongo) {
        this.mongo = mongo;
    }

    /** Ghi một câu. Trả về true nếu ghi được (bài còn IN_PROGRESS và seq mới hơn). */
    Mono<Boolean> applyOne(AnswerUpdate update) {
        return mongo.updateFirst(newerOnly(update), set(update), SurveyResponse.class)
                .map(result -> result.getMatchedCount() == 1);
    }

    /**
     * Ghi cả lô bằng một bulkWrite không theo thứ tự. Trong lô, cùng một câu của cùng một người chỉ giữ lần có seq lớn
     * nhất: người dùng đổi ý 5 lần trong lúc chờ thì chỉ tốn một lệnh ghi.
     *
     * @return số lệnh thực sự gửi xuống MongoDB (sau khi gộp)
     */
    Mono<Integer> applyAll(Collection<AnswerUpdate> updates) {
        if (updates.isEmpty()) {
            return Mono.just(0);
        }
        Map<String, AnswerUpdate> latest = new LinkedHashMap<>();
        for (AnswerUpdate update : updates) {
            latest.merge(update.responseId() + "|" + update.questionId(), update,
                    (a, b) -> a.seq() >= b.seq() ? a : b);
        }
        ReactiveBulkOperations bulk = mongo.bulkOps(BulkMode.UNORDERED, SurveyResponse.class);
        for (AnswerUpdate update : latest.values()) {
            bulk.updateOne(newerOnly(update), set(update));
        }
        return bulk.execute().thenReturn(latest.size());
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
