package com.sallylab.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.time.Duration;

/** Tham số trong application.yml, tiền tố {@code sally}. Ý nghĩa từng tham số: xem chú thích trong application.yml. */
@ConfigurationProperties(prefix = "sally")
public record SallyProperties(Cache cache, Stats stats) {

    public record Cache(Duration localTtl, long localMaxSize, Duration redisTtl, Duration notFoundTtl,
                        Duration secondDeleteDelay) {
    }

    /** flushIntervalMs chỉ được đọc trong {@code @Scheduled} của StatsFlusher. */
    public record Stats(long flushIntervalMs, int flushBatchSize) {
    }
}
