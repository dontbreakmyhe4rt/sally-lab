package com.sallylab.stats;

import com.sallylab.config.SallyProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.data.redis.core.ReactiveHashOperations;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

import java.time.Instant;
import java.util.Map;

import static org.springframework.data.mongodb.core.query.Criteria.where;

/**
 * Định kỳ chép TỔNG bộ đếm từ Redis sang MongoDB (write-behind).
 *
 * <h2>Chép tổng bằng {@code $max}, không chép phần tăng thêm bằng {@code $inc}</h2>
 * <ul>
 *   <li><b>Idempotent:</b> chép lại cùng một tổng bao nhiêu lần cũng ra cùng kết quả. Lỗi giữa chừng thì lần sau chép
 *       lại, không sợ cộng hai lần. Chép phần tăng thì phải lấy-và-xóa phần tăng trên Redis rồi {@code $inc}: hỏng ở
 *       giữa là mất hoặc cộng trùng.</li>
 *   <li><b>Không bao giờ giảm:</b> Redis khởi động lại mà mất dữ liệu thì tổng trên Redis đếm lại từ 0; {@code $max}
 *       giữ nguyên số lớn hơn đã có trong MongoDB. Đọc số liệu cũng lấy số lớn hơn giữa hai nơi (StatsService#get).</li>
 * </ul>
 *
 * <h2>Chỉ chép khảo sát có thay đổi</h2>
 * Mỗi lần đếm, StatsCounter thêm surveyId vào set {@code stats:dirty}. Ở đây lấy-và-xóa ({@code SPOP}) tối đa
 * {@code flush-batch-size} phần tử mỗi lượt. Lượt đếm đến sau lúc SPOP sẽ thêm lại surveyId, nên không bị sót.
 * Chép lỗi thì trả surveyId lại vào set để lượt sau thử lại.
 *
 * <p>Nhiều instance cùng chạy cũng an toàn: SPOP chia các khảo sát cho các instance, và {@code $max} không sợ chép trùng.
 */
@Component
public class StatsFlusher {

    private static final Logger log = LoggerFactory.getLogger(StatsFlusher.class);

    private final ReactiveStringRedisTemplate redis;
    private final ReactiveHashOperations<String, String, String> hash;
    private final ReactiveMongoTemplate mongo;
    private final SallyProperties props;

    public StatsFlusher(ReactiveStringRedisTemplate redis, ReactiveMongoTemplate mongo, SallyProperties props) {
        this.redis = redis;
        this.hash = redis.opsForHash();
        this.mongo = mongo;
        this.props = props;
    }

    /**
     * Spring 6.1+ hỗ trợ {@code @Scheduled} trên hàm trả về Mono: Spring tự subscribe mỗi lượt, và fixedDelay tính từ
     * lúc Mono hoàn tất, nên hai lượt không chồng lên nhau.
     */
    @Scheduled(fixedDelayString = "${sally.stats.flush-interval-ms}",
               initialDelayString = "${sally.stats.flush-interval-ms}")
    public Mono<Void> flush() {
        return redis.opsForSet().pop(StatsKeys.DIRTY, props.stats().flushBatchSize())
                .flatMap(this::flushOne, 8)
                .then()
                .onErrorResume(e -> {
                    log.warn("Lượt chép bộ đếm lỗi: {}", e.toString());
                    return Mono.empty();
                });
    }

    Mono<Void> flushOne(String surveyId) {
        Mono<Map<String, String>> counters = hash.entries(StatsKeys.counters(surveyId))
                .collectMap(Map.Entry::getKey, Map.Entry::getValue);
        Mono<Long> uniqueViewers = redis.opsForHyperLogLog().size(StatsKeys.uniqueViewers(surveyId));

        return Mono.zip(counters, uniqueViewers)
                .flatMap(t -> mongo.upsert(new Query(where("_id").is(surveyId)), toUpdate(t.getT1(), t.getT2()),
                        SurveyStats.class))
                .then()
                .onErrorResume(e -> {
                    log.warn("Chép bộ đếm của khảo sát {} lỗi, sẽ thử lại: {}", surveyId, e.toString());
                    return redis.opsForSet().add(StatsKeys.DIRTY, surveyId).then();
                });
    }

    private static Update toUpdate(Map<String, String> counters, long uniqueViewers) {
        Update update = new Update();
        for (String field : StatsKeys.SIMPLE_FIELDS) {
            update.max(field, Long.parseLong(counters.getOrDefault(field, "0")));
        }
        counters.forEach((field, value) -> {
            if (field.startsWith(StatsKeys.OPTION_PREFIX)) {
                update.max("options." + field.substring(StatsKeys.OPTION_PREFIX.length()), Long.parseLong(value));
            }
        });
        update.max("uniqueViewers", uniqueViewers);
        update.set("flushedAt", Instant.now());
        return update;
    }
}
