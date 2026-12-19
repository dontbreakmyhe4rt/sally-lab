package com.sallylab.survey;

import java.time.Instant;

/**
 * Thân request mở khảo sát (không bắt buộc).
 *
 * @param closesAt hạn chót của đợt thi; bỏ trống thì lấy {@code sally.exam.default-window} tính từ lúc mở
 */
public record OpenRequest(Instant closesAt) {
}
