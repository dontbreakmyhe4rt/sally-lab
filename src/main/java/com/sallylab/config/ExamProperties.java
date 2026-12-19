package com.sallylab.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.time.Duration;

/**
 * Bài thi có giới hạn thời gian ({@code sally.exam}).
 *
 * @param grace               sau hạn nộp vẫn nhận thêm chừng này: request gửi trước giờ nhưng đến muộn vì mạng, và để trải
 *                            đợt nộp dồn lúc hết giờ ra một khoảng thay vì một giây
 * @param defaultWindow       mở khảo sát không nói {@code closesAt} thì đợt thi kéo dài chừng này
 * @param maxWindow           {@code closesAt} không được xa hơn chừng này (giới hạn TTL của bản trên Redis)
 * @param autoSubmitIntervalMs chỉ được đọc trong {@code @Scheduled} của {@code AutoSubmitter}
 * @param autoSubmitBatchSize mỗi lượt tự nộp tối đa chừng này bài
 */
@ConfigurationProperties(prefix = "sally.exam")
public record ExamProperties(Duration grace, Duration defaultWindow, Duration maxWindow, long autoSubmitIntervalMs,
                             int autoSubmitBatchSize) {
}
