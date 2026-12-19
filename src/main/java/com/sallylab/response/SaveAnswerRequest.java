package com.sallylab.response;

import com.fasterxml.jackson.databind.JsonNode;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;

/**
 * Lưu một câu trả lời.
 *
 * @param value kiểu tùy loại câu hỏi (chuỗi, mảng chuỗi, số); được kiểm tra và chuẩn hóa ở {@link AnswerValidator}
 * @param seq   client tăng dần mỗi lần người dùng đổi câu trả lời CỦA CÂU NÀY (bắt đầu từ 1). Mạng có thể làm request
 *              đến sai thứ tự: chọn A rồi đổi sang B, nhưng B tới server trước A. So seq để A (cũ hơn) không đè B.
 */
public record SaveAnswerRequest(@NotNull JsonNode value, @Min(1) long seq) {
}
