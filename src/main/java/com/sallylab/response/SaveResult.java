package com.sallylab.response;

/**
 * Kết quả lưu một câu.
 * <ul>
 *   <li>direct: {@code saved=true} là đã ghi; {@code false} là bị bỏ qua vì server đã có câu mới hơn, kèm seq đang lưu.</li>
 *   <li>buffered: luôn {@code saved=true}, nghĩa là "đã nhận vào hàng đợi"; {@code currentSeq} là seq của chính request.
 *       Request cũ hơn bị bỏ khi consumer ghi. Client không cần biết: chính client đặt seq nên luôn biết bản nào mới nhất.</li>
 * </ul>
 */
public record SaveResult(boolean saved, long currentSeq) {
}
