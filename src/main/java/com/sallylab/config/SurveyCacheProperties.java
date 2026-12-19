package com.sallylab.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.time.Duration;

/**
 * Cache định nghĩa khảo sát ({@code sally.cache}). Xem {@link com.sallylab.survey.SurveyCache}.
 *
 * @param surveyTtl      Caffeine: các instance thấy việc mở/đóng trễ tối đa chừng này
 * @param surveyMaxSize  Caffeine: số khảo sát tối đa giữ trong mỗi instance
 * @param surveyRedisTtlAfterClose bản khảo sát trên Redis sống tới {@code closesAt} cộng thêm chừng này
 */
@ConfigurationProperties(prefix = "sally.cache")
public record SurveyCacheProperties(Duration surveyTtl, long surveyMaxSize, Duration surveyRedisTtlAfterClose) {
}
