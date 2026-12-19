package com.sallylab.stats;

import org.springframework.data.annotation.Id;
import org.springframework.data.mongodb.core.mapping.Document;

import java.time.Instant;
import java.util.Map;

/**
 * Ảnh chụp bộ đếm trên MongoDB, do {@link StatsFlusher} ghi định kỳ. Dùng cho báo cáo, và để còn số liệu khi Redis
 * mất dữ liệu. Trường cùng tên với trường trong hash Redis.
 *
 * <p>Kiểu Long (không phải long): document có thể thiếu trường (ví dụ chỉ được ghi bởi StatsService#rebuild).
 *
 * @param options phân bố kết quả, khóa dạng {@code "{qid}:{chỉ số lựa chọn hoặc điểm}"}
 */
@Document("survey_stats")
public record SurveyStats(@Id String surveyId, Long views, Long uniqueViewers, Long started, Long answerSaves,
                          Long submitted, Map<String, Long> options, Instant flushedAt) {
}
