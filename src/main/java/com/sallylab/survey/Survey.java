package com.sallylab.survey;

import com.fasterxml.jackson.annotation.JsonIgnore;
import org.springframework.data.annotation.Id;
import org.springframework.data.mongodb.core.mapping.Document;

import java.time.Instant;
import java.util.List;
import java.util.Optional;

/**
 * Định nghĩa một khảo sát: dữ liệu ĐỌC RẤT NHIỀU, nội dung BẤT BIẾN khi đã mở (chỉ trạng thái còn đổi: mở, đóng).
 * Mỗi lượt mở form, mỗi lần lưu một câu trả lời đều cần nó (để biết câu hỏi nào tồn tại, lựa chọn nào hợp lệ), nên nó
 * luôn được đọc qua {@link SurveyCache}, không đọc thẳng DB.
 *
 * <p>Lưu nguyên một document (câu hỏi nhúng bên trong): đọc một lần là đủ, không cần join. Form có cấu trúc động
 * (mỗi form một bộ câu hỏi khác nhau) nên document của MongoDB hợp hơn bảng quan hệ.
 *
 * @param version     tăng mỗi lần sửa hoặc đổi trạng thái. Chỉ để theo dõi.
 * @param rewardQuota số suất quà cho những người nộp bài và bấm nhận sớm nhất; null là khảo sát không có quà.
 *                    Xem {@code RewardService}.
 */
@Document("surveys")
public record Survey(@Id String id, String title, SurveyStatus status, int version,
                     List<Question> questions, Instant updatedAt, Integer rewardQuota) {

    @JsonIgnore
    public boolean hasReward() {
        return rewardQuota != null && rewardQuota > 0;
    }

    @JsonIgnore
    public Optional<Question> question(String questionId) {
        return questions.stream().filter(q -> q.id().equals(questionId)).findFirst();
    }

    @JsonIgnore
    public boolean isOpen() {
        return status == SurveyStatus.OPEN;
    }
}
