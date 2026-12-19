package com.sallylab.survey;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sallylab.cache.LocalCache;
import com.sallylab.config.SurveyCacheProperties;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.time.Instant;

/**
 * Cache định nghĩa khảo sát:
 *
 * <pre>
 *  get(id) ─► Caffeine ({@link LocalCache}, 5 giây) ─miss─► Redis survey:{id} ─miss─► MongoDB
 *                                                                              ▲
 *  mở khảo sát (admin) ── ghi MongoDB xong ── SET một lần, sống tới closesAt + 1 ngày ┘  (chỉ admin ghi)
 * </pre>
 *
 * <h2>Bản cache BẤT BIẾN</h2>
 * Khi đã mở, cả document không đổi: nội dung chỉ sửa được lúc DRAFT ({@link SurveyAdminService#update}), hạn chót
 * {@code closesAt} đặt một lần lúc mở. "Đang mở" suy ra từ đồng hồ ({@link Survey#isOpenAt}): hết giờ thì tự đóng, không
 * cần ghi gì. Vì vậy ghi Redis MỘT lần lúc mở là đúng mãi: không cần xóa cache, không cần so version.
 *
 * <h2>Vì sao ghi Redis ngay lúc phát hành, không đợi request đầu tiên</h2>
 * <ul>
 *   <li>Instance mới (autoscale đúng lúc cao điểm, deploy lại) nạp từ Redis, không dồn tải vào MongoDB đang bận ghi.</li>
 *   <li>MongoDB tạm lỗi thì instance mới khởi động vẫn có định nghĩa khảo sát để phục vụ.</li>
 * </ul>
 *
 * <h2>Vì sao Redis không thành hot key</h2>
 * Redis chỉ được đọc khi Caffeine trượt: mỗi instance tối đa một lần mỗi 5 giây cho mỗi khảo sát (gộp tải cùng key).
 * Hàng chục nghìn lượt đọc mỗi giây vẫn dừng ở Caffeine.
 *
 * <h2>Vì sao CHỈ admin ghi Redis, đường đọc không ghi</h2>
 * Nếu đường đọc ghi bản vừa đọc từ MongoDB vào Redis: một request đọc bản OPEN, admin đóng khảo sát và ghi bản CLOSED,
 * rồi request kia ghi đè bản OPEN cũ lên, Redis giữ bản sai tới hết TTL. Chỉ một bên ghi thì không có cuộc đua đó. Redis
 * mất key (Redis mất dữ liệu, chưa kịp ghi lúc mở, đã đóng tay) thì đọc MongoDB, chậm hơn một chút nhưng vẫn đúng.
 *
 * <h2>Đóng tay (khẩn cấp)</h2>
 * Ghi MongoDB rồi XÓA key trên Redis và bỏ bản Caffeine của instance này ({@link #unpublish}); instance khác thấy sau tối
 * đa TTL của Caffeine (5 giây). Không so version nên còn một cuộc đua hiếm: lệnh mở và lệnh đóng sát nhau, lệnh SET của
 * "mở" tới Redis SAU lệnh DEL của "đóng". Khi đó Redis giữ bản OPEN, nhưng thiệt hại có giới hạn: hạn nộp của mọi bài làm
 * đã bị rút về lúc đóng ({@link SurveyAdminService#close}), và bản trên Redis tự hết hạn sau {@code closesAt}.
 *
 * <h2>Chống sự cố cache</h2>
 * <ul>
 *   <li><b>Stampede</b> và <b>penetration</b>: {@link LocalCache#get} gộp các lần tải cùng key và cache cả kết quả
 *       "không có" (chỉ trong Caffeine, không ghi Redis).</li>
 *   <li><b>Redis lỗi:</b> đọc thì chuyển sang MongoDB; ghi lúc mở hay xóa lúc đóng thì chỉ log, không làm hỏng thao tác quản trị.</li>
 * </ul>
 */
@Component
public class SurveyCache {

    private static final Logger log = LoggerFactory.getLogger(SurveyCache.class);

    /** Tên cache trong metrics ({@code cache.gets{cache=surveys}}). */
    static final String CACHE = "surveys";

    private final ReactiveMongoTemplate mongo;
    private final ReactiveStringRedisTemplate redis;
    private final ObjectMapper json;
    private final Duration redisTtlAfterClose;
    private final LocalCache<String, Survey> local;

    public SurveyCache(ReactiveMongoTemplate mongo, ReactiveStringRedisTemplate redis, ObjectMapper json,
                       SurveyCacheProperties props, ObjectProvider<MeterRegistry> registry) {
        this.mongo = mongo;
        this.redis = redis;
        this.json = json;
        this.redisTtlAfterClose = props.surveyRedisTtlAfterClose();
        this.local = LocalCache.of(CACHE, props.surveyTtl(), props.surveyMaxSize(),
                registry.getIfAvailable());
    }

    /** Rỗng nếu khảo sát không tồn tại. */
    public Mono<Survey> get(String id) {
        return local.get(id, this::loadFromRedisOrMongo);
    }

    /** Nạp trước vào Caffeine của instance này, để những người vào đầu tiên không phải chờ. */
    public Mono<Void> warmUp(String id) {
        return get(id).then();
    }

    /**
     * Gọi SAU KHI đã ghi MongoDB, lúc mở khảo sát: ghi bản đã mở vào Redis bằng một lệnh SET, sống tới {@code closesAt}
     * cộng {@code survey-redis-ttl-after-close} rồi Redis tự dọn; sau đó bỏ bản Caffeine của instance này để lần đọc sau
     * thấy ngay. Redis lỗi thì chỉ log: MongoDB đã đúng, instance khác đọc MongoDB khi không thấy trên Redis.
     */
    public Mono<Void> publish(Survey survey) {
        return Mono.fromCallable(() -> json.writeValueAsString(survey))
                .flatMap(value -> redis.opsForValue().set(key(survey.id()), value, redisTtl(survey)))
                .onErrorResume(e -> {
                    log.warn("Không ghi được khảo sát {} vào Redis, instance khác sẽ đọc MongoDB: {}", survey.id(), e.toString());
                    return Mono.empty();
                })
                .then(Mono.<Void>fromRunnable(() -> local.evict(survey.id())));
    }

    /** Đóng tay: xóa bản trên Redis và bỏ bản Caffeine của instance này. Redis lỗi thì chỉ log (bản cũ tự hết hạn). */
    public Mono<Void> unpublish(String id) {
        return redis.delete(key(id))
                .onErrorResume(e -> {
                    log.warn("Không xóa được khảo sát {} trên Redis, bản cũ sống tới hết TTL: {}", id, e.toString());
                    return Mono.empty();
                })
                .then(Mono.<Void>fromRunnable(() -> local.evict(id)));
    }

    private Duration redisTtl(Survey survey) {
        Duration untilClose = survey.closesAt() == null ? Duration.ZERO : Duration.between(Instant.now(), survey.closesAt());
        return (untilClose.isNegative() ? Duration.ZERO : untilClose).plus(redisTtlAfterClose);
    }

    /** Bỏ bản Caffeine của instance NÀY (ví dụ sau khi sửa bản nháp: bản nháp không nằm trên Redis). */
    public void evict(String id) {
        local.evict(id);
    }

    // ------------------------------------------------------------------ tải khi Caffeine trượt

    private Mono<Survey> loadFromRedisOrMongo(String id) {
        return redis.opsForValue().get(key(id))
                .map(this::decode)
                // Redis lỗi hoặc dữ liệu hỏng: coi như không có, đọc MongoDB. Redis sập thì chậm hơn chứ không chết.
                .onErrorResume(e -> {
                    log.warn("Đọc khảo sát {} từ Redis lỗi, chuyển sang MongoDB: {}", id, e.toString());
                    return Mono.empty();
                })
                // KHÔNG ghi lại vào Redis ở đây: chỉ admin ghi (xem javadoc đầu class).
                .switchIfEmpty(Mono.defer(() -> mongo.findById(id, Survey.class)));
    }

    private Survey decode(String value) {
        try {
            return json.readValue(value, Survey.class);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Bản khảo sát trên Redis hỏng", e);
        }
    }

    static String key(String id) {
        return "survey:" + id;
    }
}
