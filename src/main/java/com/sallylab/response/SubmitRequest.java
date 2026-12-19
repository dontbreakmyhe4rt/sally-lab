package com.sallylab.response;

import java.util.Map;

/**
 * Body (không bắt buộc) của nộp bài: BẢN SAO câu trả lời mà client đang giữ, mỗi câu kèm seq cuối cùng client đã gửi.
 *
 * <p>Đây là đối chiếu đầu-cuối cho chế độ buffered: câu trả lời đã được báo "lưu thành công" nhưng mới nằm trên Redis
 * thì có thể mất (Redis chết trong cửa sổ AOF everysec, chuyển sang replica chưa kịp sao chép). Trình duyệt luôn giữ
 * đủ câu trả lời trên màn hình, nên khi nộp gửi kèm, server bổ sung câu còn thiếu. Điều kiện seq đảm bảo bản sao của
 * client KHÔNG đè được câu mới hơn mà server đã có.
 *
 * <pre>
 * {"answers": {"q1": {"value": "A", "seq": 2}, "q4": {"value": 5, "seq": 1}}}
 * </pre>
 *
 * Không gửi body thì nộp như cũ (chỉ dựa vào dữ liệu trên server).
 */
public record SubmitRequest(Map<String, SaveAnswerRequest> answers) {

    public Map<String, SaveAnswerRequest> answersOrEmpty() {
        return answers == null ? Map.of() : answers;
    }
}
