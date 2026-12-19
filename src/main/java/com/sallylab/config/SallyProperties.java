package com.sallylab.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.time.Duration;
import java.util.Map;

/** Tham số trong application.yml, tiền tố {@code sally}. Ý nghĩa từng tham số: xem chú thích trong application.yml. */
@ConfigurationProperties(prefix = "sally")
public record SallyProperties(Cache cache, Stats stats, Autosave autosave, Protection protection) {

    /**
     * @param specs          mọi cache trong JVM của ứng dụng, theo tên. Xem {@code LocalCaches}.
     * @param surveyRedisTtl bản khảo sát ghi vào Redis lúc mở/đóng sống bao lâu. Xem {@code SurveyCache}.
     */
    public record Cache(Map<String, Spec> specs, Duration surveyRedisTtl) {

        public record Spec(Duration ttl, long maxSize) {
        }
    }

    /** flushIntervalMs chỉ được đọc trong {@code @Scheduled} của StatsFlusher. */
    public record Stats(long flushIntervalMs, int flushBatchSize) {
    }

    /** reclaimIntervalMs chỉ được đọc trong {@code @Scheduled} của AnswerStreamConsumer. */
    public record Autosave(AutosaveMode mode, String stream, String deadLetterStream, String group, int batchSize,
                           Duration idleDelay, long reclaimIntervalMs, Duration reclaimMinIdle, int maxDeliveries,
                           Duration draftTtl) {

        public boolean buffered() {
            return mode == AutosaveMode.BUFFERED;
        }
    }

    public enum AutosaveMode {
        /** Mỗi lần lưu một câu là một lần ghi MongoDB. */
        DIRECT,
        /** Ghi Redis (bản nháp + stream) rồi trả lời ngay; consumer gom thành bulkWrite sang MongoDB. */
        BUFFERED
    }

    public record Protection(int maxInFlight, Duration requestTimeout, RateLimit rateLimit) {

        public record RateLimit(boolean enabled, int capacity, double refillPerSecond, Duration redisTimeout) {
        }
    }
}
