package com.sallylab;

import org.springframework.test.context.TestPropertySource;

/**
 * Chạy lại toàn bộ {@link ResponseFlowTest} ở chế độ autosave {@code direct} (mỗi lần lưu là một lần ghi MongoDB).
 * Spring tạo một context riêng cho class này; MongoDB và Redis vẫn dùng chung container.
 */
@TestPropertySource(properties = "sally.autosave.mode=direct")
class DirectResponseFlowTest extends ResponseFlowTest {
}
