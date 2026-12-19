package com.sallylab.survey;

import com.fasterxml.jackson.annotation.JsonIgnore;
import org.springframework.data.annotation.Id;
import org.springframework.data.mongodb.core.mapping.Document;

import java.time.Instant;
import java.util.List;
import java.util.Optional;

/**
 * Định nghĩa một khảo sát: dữ liệu ĐỌC RẤT NHIỀU, BẤT BIẾN khi đã mở (chỉ đóng tay khẩn cấp mới đổi nó).
 * Mỗi lượt mở form, mỗi lần lưu một câu trả lời đều cần nó (để biết câu hỏi nào tồn tại, lựa chọn nào hợp lệ), nên nó
 * luôn được đọc qua {@link SurveyCache}, không đọc thẳng DB.
 *
 * <p>Lưu nguyên một document (câu hỏi nhúng bên trong): đọc một lần là đủ, không cần join. Form có cấu trúc động
 * (mỗi form một bộ câu hỏi khác nhau) nên document của MongoDB hợp hơn bảng quan hệ.
 *
 * <h2>Bài thi có giới hạn thời gian</h2>
 * {@code timeLimitSeconds} là nội dung (sửa được lúc DRAFT). {@code closesAt} đặt MỘT lần lúc mở rồi không đổi. Vì vậy
 * khi đã mở, cả document là BẤT BIẾN: "đang mở" suy ra từ đồng hồ ({@link #isOpenAt}), hết giờ thì tự đóng, không cần
 * ghi gì, cache không bao giờ cũ.
 *
 * @param version          tăng mỗi lần sửa hoặc đổi trạng thái. Chỉ để theo dõi.
 * @param timeLimitSeconds thời gian làm bài của mỗi người, tính từ lúc bắt đầu
 * @param closesAt         hạn chót của cả đợt thi; null khi còn DRAFT
 */
@Document("surveys")
public record Survey(@Id String id, String title, SurveyStatus status, int version,
                     List<Question> questions, Instant updatedAt, int timeLimitSeconds, Instant closesAt) {

    @JsonIgnore
    public Optional<Question> question(String questionId) {
        return questions.stream().filter(q -> q.id().equals(questionId)).findFirst();
    }

    /** Đã phát hành và chưa bị đóng tay. Hạn chót xét riêng: {@link #isOpenAt}, và hạn nộp của từng bài làm. */
    @JsonIgnore
    public boolean isOpen() {
        return status == SurveyStatus.OPEN;
    }

    /** Nhận người bắt đầu làm mới: đã mở (và chưa bị đóng tay), và chưa tới hạn chót của đợt thi. */
    @JsonIgnore
    public boolean isOpenAt(Instant now) {
        return status == SurveyStatus.OPEN && closesAt != null && now.isBefore(closesAt);
    }

    /**
     * Hạn nộp của một người bắt đầu lúc {@code startedAt}: hết thời gian làm bài, hoặc hết đợt thi, cái nào tới trước.
     * Người vào muộn sát giờ đóng không được đủ thời gian làm bài.
     */
    @JsonIgnore
    public Instant deadlineFor(Instant startedAt) {
        Instant byTimeLimit = startedAt.plusSeconds(timeLimitSeconds);
        return closesAt != null && closesAt.isBefore(byTimeLimit) ? closesAt : byTimeLimit;
    }
}
