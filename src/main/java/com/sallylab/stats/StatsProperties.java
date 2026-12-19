package com.sallylab.stats;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Bộ đếm ({@code sally.stats}). {@code flushIntervalMs} chỉ được đọc trong {@code @Scheduled} của {@link StatsFlusher}.
 *
 * @param flushBatchSize số khảo sát chép sang MongoDB mỗi lần
 */
@ConfigurationProperties(prefix = "sally.stats")
public record StatsProperties(long flushIntervalMs, int flushBatchSize) {
}
