package com.sallylab.survey;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sallylab.cache.LocalCache;
import com.sallylab.config.SallyProperties;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.List;

/**
 * Cache định nghĩa khảo sát:
 *
 * <pre>
 *  get(id) ─► Caffeine ({@link LocalCache}, 5 giây) ─miss─► Redis survey:{id} ─miss─► MongoDB
 *                                                                              ▲
 *  mở / đóng khảo sát (admin) ── ghi MongoDB xong ── ghi bản mới vào Redis ────┘  (chỉ admin ghi, chỉ ghi version mới hơn)
 * </pre>
 *
 * <h2>Vì sao ghi Redis ngay lúc phát hành, không đợi request đầu tiên</h2>
 * Nội dung khảo sát BẤT BIẾN khi đã mở ({@link SurveyAdminService#update} chỉ sửa được lúc DRAFT), nên ghi một lần lúc mở
 * là đúng mãi, không cần cơ chế xóa cache. Lợi ích:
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
 * rồi request kia ghi đè bản OPEN cũ lên, Redis giữ bản sai tới hết TTL (rất dài). Chỉ một bên ghi thì không có cuộc đua
 * đó. Redis mất key (Redis mất dữ liệu, chưa kịp ghi lúc mở) thì đọc MongoDB, chậm hơn một chút nhưng vẫn đúng.
 *
 * <h2>Chỉ ghi version mới hơn</h2>
 * Mỗi lần đổi trạng thái tăng {@code version}. Script {@code PUBLISH_IF_NEWER} so version trong Redis với bản sắp ghi,
 * nên hai lệnh mở và đóng sát nhau mà đến Redis sai thứ tự thì bản cũ cũng không đè được bản mới.
 *
 * <h2>Trạng thái còn đổi</h2>
 * Mở và đóng đổi {@code status}: instance xử lý request quản trị ghi Redis rồi bỏ bản Caffeine của mình ({@link #publish});
 * instance khác thấy sau tối đa TTL của Caffeine (5 giây). Một bản cache mang trạng thái OPEN luôn có nội dung đúng, vì
 * nội dung không đổi sau khi mở.
 *
 * <h2>Chống sự cố cache</h2>
 * <ul>
 *   <li><b>Stampede</b> và <b>penetration</b>: {@link LocalCache#get} gộp các lần tải cùng key và cache cả kết quả
 *       "không có" (chỉ trong Caffeine, không ghi Redis).</li>
 *   <li><b>Redis lỗi:</b> đọc thì chuyển sang MongoDB; ghi lúc mở/đóng thì chỉ log, không làm hỏng thao tác quản trị.</li>
 * </ul>
 */
@Component
public class SurveyCache {

    private static final Logger log = LoggerFactory.getLogger(SurveyCache.class);

    /** Tên cache trong metrics ({@code cache.gets{cache=surveys}}). */
    static final String CACHE = "surveys";

    /**
     * Ghi bản khảo sát nếu Redis chưa có, hoặc có nhưng version nhỏ hơn. Trả 1 nếu đã ghi, 0 nếu bỏ qua (bản cũ hơn).
     * KEYS[1] = survey:{id}; ARGV[1] = JSON; ARGV[2] = version; ARGV[3] = TTL (ms).
     */
    private static final RedisScript<Long> PUBLISH_IF_NEWER = RedisScript.of("""
            local current = redis.call('GET', KEYS[1])
            if current then
              local ok, decoded = pcall(cjson.decode, current)
              if ok and tonumber(decoded['version']) and tonumber(decoded['version']) >= tonumber(ARGV[2]) then
                return 0
              end
            end
            redis.call('SET', KEYS[1], ARGV[1], 'PX', ARGV[3])
            return 1
            """, Long.class);

    private final ReactiveMongoTemplate mongo;
    private final ReactiveStringRedisTemplate redis;
    private final ObjectMapper json;
    private final Duration redisTtl;
    private final LocalCache<String, Survey> local;

    public SurveyCache(ReactiveMongoTemplate mongo, ReactiveStringRedisTemplate redis, ObjectMapper json,
                       SallyProperties props, ObjectProvider<MeterRegistry> registry) {
        this.mongo = mongo;
        this.redis = redis;
        this.json = json;
        this.redisTtl = props.cache().surveyRedisTtl();
        this.local = LocalCache.of(CACHE, props.cache().surveyTtl(), props.cache().surveyMaxSize(),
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
     * Gọi SAU KHI đã ghi MongoDB, mỗi lần mở hoặc đóng khảo sát: ghi bản mới vào Redis (chỉ khi version mới hơn), rồi bỏ
     * bản Caffeine của instance này để lần đọc sau thấy ngay. Redis lỗi thì chỉ log: MongoDB đã đúng, instance khác đọc
     * MongoDB khi không thấy trên Redis.
     */
    public Mono<Void> publish(Survey survey) {
        return Mono.fromCallable(() -> json.writeValueAsString(survey))
                .flatMap(value -> redis.execute(PUBLISH_IF_NEWER, List.of(key(survey.id())),
                        List.of(value, String.valueOf(survey.version()), String.valueOf(redisTtl.toMillis()))).next())
                .doOnNext(written -> {
                    if (written == 0) {
                        log.info("Redis đã có bản mới hơn của khảo sát {} (version {}), bỏ qua", survey.id(), survey.version());
                    }
                })
                .onErrorResume(e -> {
                    log.warn("Không ghi được khảo sát {} vào Redis, instance khác sẽ đọc MongoDB: {}", survey.id(), e.toString());
                    return Mono.empty();
                })
                .then(Mono.<Void>fromRunnable(() -> local.evict(survey.id())));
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
