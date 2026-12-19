package com.sallylab.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.time.Duration;

/**
 * Lưu câu trả lời ({@code sally.autosave}). {@code reclaimIntervalMs} chỉ được đọc trong {@code @Scheduled} của
 * {@link com.sallylab.response.AnswerStreamConsumer}.
 *
 * <p>{@code draftKeepAfterDeadline}: bản nháp trên Redis sống tới hạn nộp cộng thêm chừng này. Phải dài hơn hẳn
 * grace + chu kỳ của job tự nộp + độ trễ của consumer: job nộp hộ cần đọc bản nháp để lấy những câu còn trong hàng đợi.
 */
@ConfigurationProperties(prefix = "sally.autosave")
public record AutosaveProperties(Mode mode, String stream, String deadLetterStream, String group, int batchSize,
                                 Duration idleDelay, long reclaimIntervalMs, Duration reclaimMinIdle, int maxDeliveries,
                                 Duration draftKeepAfterDeadline) {

    public boolean buffered() {
        return mode == Mode.BUFFERED;
    }

    public enum Mode {
        /** Mỗi lần lưu một câu là một lần ghi MongoDB. */
        DIRECT,
        /** Ghi Redis (bản nháp + stream) rồi trả lời ngay; consumer gom thành bulkWrite sang MongoDB. */
        BUFFERED
    }
}
