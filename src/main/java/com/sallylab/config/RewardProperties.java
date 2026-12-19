package com.sallylab.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.time.Duration;

/**
 * Suất quà ({@code sally.reward}).
 *
 * @param soldOutTtl cờ "hết suất" sống trong JVM bao lâu. Xem {@link com.sallylab.reward.RewardService}.
 */
@ConfigurationProperties(prefix = "sally.reward")
public record RewardProperties(Duration soldOutTtl) {
}
