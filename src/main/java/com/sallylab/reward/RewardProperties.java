package com.sallylab.reward;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.time.Duration;

/**
 * Suất quà ({@code sally.reward}).
 *
 * @param soldOutTtl cờ "hết suất" sống trong JVM bao lâu. Xem {@link RewardService}.
 */
@ConfigurationProperties(prefix = "sally.reward")
public record RewardProperties(Duration soldOutTtl) {
}
