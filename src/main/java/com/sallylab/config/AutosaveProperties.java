package com.sallylab.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.time.Duration;

/**
 * Lưu câu trả lời ({@code sally.autosave}). {@code reclaimIntervalMs} chỉ được đọc trong {@code @Scheduled} của
 * {@link com.sallylab.response.AnswerStreamConsumer}.
 */
@ConfigurationProperties(prefix = "sally.autosave")
public record AutosaveProperties(Mode mode, String stream, String deadLetterStream, String group, int batchSize,
                                 Duration idleDelay, long reclaimIntervalMs, Duration reclaimMinIdle, int maxDeliveries,
                                 Duration draftTtl) {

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
