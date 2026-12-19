package com.sallylab.stats;

import java.util.Map;

/** Số liệu trả cho client: số lớn hơn giữa Redis (mới nhất) và MongoDB (ảnh chụp), xem StatsService#get. */
public record StatsView(String surveyId, long views, long uniqueViewers, long started, long answerSaves,
                        long submitted, Map<String, Long> options) {
}
