package com.sallylab.stats;

import com.sallylab.response.ResponseStatus;
import com.sallylab.response.SurveyResponse;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.data.redis.core.ReactiveHashOperations;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;

import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;

import static org.springframework.data.mongodb.core.query.Criteria.where;

/** Đọc số liệu, và tính lại bộ đếm từ dữ liệu gốc. */
@Service
public class StatsService {

    private static final Logger log = LoggerFactory.getLogger(StatsService.class);

    private final ReactiveStringRedisTemplate redis;
    private final ReactiveHashOperations<String, String, String> hash;
    private final ReactiveMongoTemplate mongo;

    public StatsService(ReactiveStringRedisTemplate redis, ReactiveMongoTemplate mongo) {
        this.redis = redis;
        this.hash = redis.opsForHash();
        this.mongo = mongo;
    }

    /**
     * Lấy số LỚN HƠN giữa Redis (mới nhất, có thể mất khi Redis khởi động lại) và MongoDB (ảnh chụp, trễ tối đa một
     * chu kỳ chép). Redis lỗi thì vẫn trả được số liệu từ MongoDB.
     */
    public Mono<StatsView> get(String surveyId) {
        Mono<Map<String, String>> live = hash.entries(StatsKeys.counters(surveyId))
                .collectMap(Map.Entry::getKey, Map.Entry::getValue)
                .onErrorResume(e -> {
                    log.warn("Đọc bộ đếm Redis lỗi, dùng số liệu MongoDB: {}", e.toString());
                    return Mono.just(Map.of());
                });
        Mono<Long> liveUniqueViewers = redis.opsForHyperLogLog().size(StatsKeys.uniqueViewers(surveyId))
                .onErrorReturn(0L);
        Mono<Optional<SurveyStats>> snapshot = mongo.findById(surveyId, SurveyStats.class)
                .map(Optional::of)
                .defaultIfEmpty(Optional.empty());

        return Mono.zip(live, liveUniqueViewers, snapshot)
                .map(t -> merge(surveyId, t.getT1(), t.getT2(), t.getT3().orElse(null)));
    }

    /**
     * Tính lại started và submitted từ bảng responses (nguồn sự thật), ghi đè cả Redis lẫn MongoDB.
     * Dùng khi nghi bộ đếm lệch: pod chết giữa lúc nộp bài và lúc đếm, Redis mất dữ liệu...
     *
     * <p>Bộ đếm là dữ liệu DẪN XUẤT: started/submitted luôn tính lại được. views và người xem duy nhất thì không (không
     * lưu từng lượt xem), nên chỉ là số gần đúng. Phân bố lựa chọn cũng tính lại được bằng aggregation trên các bài đã
     * nộp: để làm bài tập.
     *
     * <p>Lượt bắt đầu/nộp xảy ra ĐÚNG lúc đang tính lại có thể lệch 1–2 đơn vị: chạy lúc ít tải.
     */
    public Mono<StatsView> rebuild(String surveyId) {
        Mono<Long> started = mongo.count(new Query(where("surveyId").is(surveyId)), SurveyResponse.class);
        Mono<Long> submitted = mongo.count(new Query(where("surveyId").is(surveyId)
                .and("status").is(ResponseStatus.SUBMITTED)), SurveyResponse.class);

        return Mono.zip(started, submitted).flatMap(t -> {
            Map<String, String> values = Map.of(
                    StatsKeys.STARTED, String.valueOf(t.getT1()),
                    StatsKeys.SUBMITTED, String.valueOf(t.getT2()));
            Update snapshot = new Update().set(StatsKeys.STARTED, t.getT1()).set(StatsKeys.SUBMITTED, t.getT2());
            return hash.putAll(StatsKeys.counters(surveyId), values)
                    .then(mongo.upsert(new Query(where("_id").is(surveyId)), snapshot, SurveyStats.class));
        }).then(get(surveyId));
    }

    private static StatsView merge(String surveyId, Map<String, String> live, long liveUniqueViewers, SurveyStats saved) {
        Map<String, Long> options = new TreeMap<>();
        if (saved != null && saved.options() != null) {
            options.putAll(saved.options());
        }
        Map<String, Long> simple = new HashMap<>();
        live.forEach((field, value) -> {
            long n = Long.parseLong(value);
            if (field.startsWith(StatsKeys.OPTION_PREFIX)) {
                options.merge(field.substring(StatsKeys.OPTION_PREFIX.length()), n, Long::max);
            } else {
                simple.put(field, n);
            }
        });
        return new StatsView(surveyId,
                Math.max(simple.getOrDefault(StatsKeys.VIEWS, 0L), orZero(saved == null ? null : saved.views())),
                Math.max(liveUniqueViewers, orZero(saved == null ? null : saved.uniqueViewers())),
                Math.max(simple.getOrDefault(StatsKeys.STARTED, 0L), orZero(saved == null ? null : saved.started())),
                Math.max(simple.getOrDefault(StatsKeys.ANSWER_SAVES, 0L), orZero(saved == null ? null : saved.answerSaves())),
                Math.max(simple.getOrDefault(StatsKeys.SUBMITTED, 0L), orZero(saved == null ? null : saved.submitted())),
                options);
    }

    private static long orZero(Long value) {
        return value == null ? 0L : value;
    }
}
