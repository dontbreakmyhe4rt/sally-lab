package com.sallylab.response;

import org.springframework.data.annotation.Id;
import org.springframework.data.mongodb.core.index.CompoundIndex;
import org.springframework.data.mongodb.core.mapping.Document;

import java.time.Instant;
import java.util.Map;

/**
 * Bài làm của MỘT người cho MỘT khảo sát: một document duy nhất, mỗi câu trả lời là một trường trong {@code answers}.
 *
 * <h2>Vì sao một document cho cả bài làm (không phải mỗi câu trả lời một document)</h2>
 * <ul>
 *   <li>Lưu một câu = một câu UPDATE {@code $set answers.<qid>} trên một document: nguyên tử, không cần transaction.</li>
 *   <li>Đọc lại cả bài (khi người dùng mở lại form) chỉ là một lần đọc theo {@code _id}.</li>
 *   <li>Document nhỏ (vài chục câu), xa giới hạn 16MB.</li>
 * </ul>
 *
 * <h2>Vì sao _id = surveyId:userId</h2>
 * Mỗi người chỉ có một bài cho mỗi khảo sát. Dùng chính cặp đó làm khóa thì "bắt đầu làm" gọi bao nhiêu lần, từ bao
 * nhiêu tab, cũng chỉ ra một document (MongoDB tự thử lại upsert khi trùng _id). Không cần khóa phân tán.
 *
 * <h2>Ghi phân tán, không có hot key</h2>
 * Hàng chục nghìn người ghi cùng lúc nhưng mỗi người ghi document CỦA MÌNH, nên không tranh chấp nhau. Khác hẳn
 * bộ đếm (mọi người cùng tăng MỘT con số): cái đó phải tách sang Redis (xem branch {@code full-features}).
 * Khi cần chia shard, khóa shard nên là {@code _id} dạng hashed: các bài làm rải đều trên các shard.
 *
 * @param deadline hạn nộp của người này, tính theo giờ SERVER lúc bắt đầu ({@link com.sallylab.survey.Survey#deadlineFor}).
 *                 Ghi bằng {@code $setOnInsert}: bấm "bắt đầu" lại không làm đồng hồ chạy lại từ đầu.
 */
@Document("responses")
@CompoundIndex(name = "survey_status", def = "{'surveyId': 1, 'status': 1}")
@CompoundIndex(name = "status_deadline", def = "{'status': 1, 'deadline': 1}")   // job tự nộp tìm bài quá hạn
public record SurveyResponse(@Id String id, String surveyId, String userId, ResponseStatus status,
                             Map<String, Answer> answers, Instant startedAt, Instant updatedAt, Instant submittedAt,
                             Instant deadline) {

    public static String idOf(String surveyId, String userId) {
        return surveyId + ":" + userId;
    }

    /** answers có thể null nếu document được tạo bởi phiên bản cũ; luôn đọc qua hàm này. */
    public Map<String, Answer> answersOrEmpty() {
        return answers == null ? Map.of() : answers;
    }

    /**
     * @param value giá trị đã chuẩn hóa: String (chọn một, tự luận), List&lt;String&gt; (chọn nhiều), Integer (chấm điểm)
     * @param seq   số thứ tự do client tăng dần cho từng câu. Request đến sau nhưng mang seq nhỏ hơn bị bỏ qua.
     */
    public record Answer(Object value, long seq, Instant at) {
    }
}
