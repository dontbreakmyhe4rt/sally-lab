package com.sallylab.reward;

/**
 * @param remaining số suất còn lại (theo Redis); -1 nếu chưa khởi tạo
 * @param won       người dùng hiện tại đã nhận quà chưa (đọc MongoDB, nguồn sự thật)
 */
public record RewardView(long remaining, boolean won) {
}
