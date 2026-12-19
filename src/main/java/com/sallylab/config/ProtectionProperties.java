package com.sallylab.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.time.Duration;

/**
 * Chống quá tải ({@code sally.protection}). Xem {@link com.sallylab.web.LoadSheddingFilter} và {@link com.sallylab.web.RateLimitFilter}.
 *
 * @param maxInFlight    số request đang xử lý tối đa trên một instance; vượt thì 503
 * @param requestTimeout request chạy quá chừng này thì cắt, trả 503
 */
@ConfigurationProperties(prefix = "sally.protection")
public record ProtectionProperties(int maxInFlight, Duration requestTimeout, RateLimit rateLimit) {

    /** Token bucket cho mỗi người dùng trên Redis. */
    public record RateLimit(boolean enabled, int capacity, double refillPerSecond, Duration redisTimeout) {
    }
}
