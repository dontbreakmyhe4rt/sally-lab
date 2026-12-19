package com.sallylab.survey;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.benmanes.caffeine.cache.AsyncCache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.sallylab.config.SallyProperties;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.stereotype.Component;
import reactor.core.Disposable;
import reactor.core.publisher.Mono;
import reactor.util.retry.Retry;

import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Cache 2 tầng cho định nghĩa khảo sát (mô hình cache-aside):
 *
 * <pre>
 *  get(id) ─► Tầng 1: Caffeine (trong JVM, 5s) ─miss─► Tầng 2: Redis (dùng chung, 10 phút ± 10%) ─miss─► MongoDB
 * </pre>
 *
 * <h2>Vì sao 2 tầng</h2>
 * <ul>
 *   <li>Đầu đợt khảo sát, hàng chục nghìn người đọc CÙNG MỘT key. Chỉ dùng Redis thì mọi request dồn vào một node
 *       Redis (hot key). Tầng 1 trong JVM chặn phần lớn trước khi tới Redis, không tốn mạng.</li>
 *   <li>Chỉ dùng tầng 1 thì mỗi instance tự đọc DB, và sửa khảo sát xong rất khó làm mới đồng loạt.</li>
 * </ul>
 *
 * <h2>Chống 3 sự cố cache</h2>
 * <ul>
 *   <li><b>Stampede</b> (key hết hạn, hàng nghìn request cùng đọc DB): {@code AsyncCache.get(key, loader)} của Caffeine
 *       GỘP các lần tải cùng key trong một JVM: request đầu tải, các request sau chờ chung một future. Cả cụm chỉ còn
 *       tối đa N lần đọc DB với N là số instance.</li>
 *   <li><b>Avalanche</b> (nhiều key hết hạn cùng lúc): TTL ở Redis cộng độ lệch ngẫu nhiên.</li>
 *   <li><b>Penetration</b> (id không tồn tại, lần nào cũng xuống DB): cache cả kết quả "không có" với TTL ngắn.</li>
 * </ul>
 *
 * <h2>Làm mới khi sửa khảo sát</h2>
 * Sửa DB trước, rồi XÓA cache (không ghi đè cache): xem {@link #invalidate}.
 */
@Component
public class SurveyCache {

    private static final Logger log = LoggerFactory.getLogger(SurveyCache.class);

    /** Kênh Redis Pub/Sub báo mọi instance xóa tầng 1 khi một khảo sát bị sửa. */
    static final String INVALIDATE_CHANNEL = "survey-invalidated";
    private static final String NOT_FOUND = "__NOT_FOUND__";

    private final ReactiveMongoTemplate mongo;
    private final ReactiveStringRedisTemplate redis;
    private final ObjectMapper json;
    private final SallyProperties.Cache props;
    /** Giá trị là Optional để cache được cả "không tồn tại" (Caffeine không lưu null). */
    private final AsyncCache<String, Optional<Survey>> local;
    private Disposable invalidationSubscription;

    public SurveyCache(ReactiveMongoTemplate mongo, ReactiveStringRedisTemplate redis, ObjectMapper json,
                       SallyProperties props) {
        this.mongo = mongo;
        this.redis = redis;
        this.json = json;
        this.props = props.cache();
        this.local = Caffeine.newBuilder()
                .expireAfterWrite(this.props.localTtl())
                .maximumSize(this.props.localMaxSize())
                .buildAsync();
    }

    /** Rỗng nếu khảo sát không tồn tại. */
    public Mono<Survey> get(String id) {
        // suppressCancel = true: future này được CHIA SẺ giữa nhiều request đang chờ cùng key. Một client ngắt kết nối
        // không được hủy future, nếu không các request khác đang chờ chung sẽ lỗi theo.
        return Mono.fromFuture(() -> local.get(id, (key, executor) -> loadFromRedisOrMongo(key).toFuture()), true)
                .mapNotNull(found -> found.orElse(null));
    }

    /**
     * Gọi SAU KHI đã cập nhật MongoDB. Thứ tự: xóa tầng 1 của instance này, xóa Redis, báo các instance khác
     * xóa tầng 1 của họ; chờ một chút rồi làm lại đúng các bước đó lần nữa.
     *
     * <p>Vì sao XÓA chứ không GHI giá trị mới vào cache: hai lần sửa song song có thể ghi cache theo thứ tự ngược với DB,
     * để lại bản cũ cho tới khi hết TTL. Xóa thì lần đọc sau tự nạp bản mới nhất.
     *
     * <p>Vì sao xóa LẦN 2 (delayed double delete): một request đọc bắt đầu TRƯỚC khi sửa có thể đọc bản cũ từ DB,
     * rồi ghi vào Redis SAU lần xóa đầu. Lần xóa thứ hai dọn bản cũ đó. Vẫn còn sót thì TTL là lưới an toàn cuối.
     *
     * <p>Mono này chỉ hoàn tất SAU lần xóa thứ hai, nên API quản trị chậm thêm {@code second-delete-delay} (1 giây).
     * Chấp nhận được vì đây là luồng hiếm. Đổi lại: ai gọi xong hàm này (ví dụ nạp sẵn cache khi mở khảo sát) chắc chắn
     * không bị lần xóa thứ hai xóa mất kết quả của mình.
     *
     * <p>Lỗi Redis ở đây chỉ được log: DB đã cập nhật xong, cache cũ tự hết hạn theo TTL.
     */
    public Mono<Void> invalidate(String id) {
        return deleteEverywhere(id)
                .then(Mono.delay(props.secondDeleteDelay()))
                .then(deleteEverywhere(id))
                .onErrorResume(e -> {
                    log.warn("Không xóa được cache của khảo sát {}: {}", id, e.toString());
                    return Mono.empty();
                });
    }

    /** Xóa tầng 1 của instance này, xóa Redis, rồi báo các instance khác xóa tầng 1 của họ. */
    private Mono<Void> deleteEverywhere(String id) {
        return Mono.fromRunnable(() -> local.synchronous().invalidate(id))
                .then(redis.delete(key(id)))
                .then(redis.convertAndSend(INVALIDATE_CHANNEL, id))
                .then();
    }

    /** Nạp trước vào cache, ví dụ ngay khi mở khảo sát, để những người vào đầu tiên không phải chờ đọc DB. */
    public Mono<Void> warmUp(String id) {
        return get(id).then();
    }

    /**
     * Nghe kênh Pub/Sub để xóa tầng 1. Pub/Sub của Redis không bền: instance mất kết nối lúc đó sẽ không nhận được
     * thông báo. Chấp nhận được vì tầng 1 chỉ sống {@code local-ttl} (5 giây): lệch tối đa chừng ấy.
     */
    @EventListener(ApplicationReadyEvent.class)
    public void listenForInvalidations() {
        invalidationSubscription = redis.listenToChannel(INVALIDATE_CHANNEL)
                .doOnNext(message -> local.synchronous().invalidate(message.getMessage()))
                .retryWhen(Retry.backoff(Long.MAX_VALUE, Duration.ofSeconds(1)).maxBackoff(Duration.ofSeconds(30)))
                .subscribe();
    }

    @PreDestroy
    void stopListening() {
        if (invalidationSubscription != null) {
            invalidationSubscription.dispose();
        }
    }

    // ------------------------------------------------------------------ tải khi cache miss

    private Mono<Optional<Survey>> loadFromRedisOrMongo(String id) {
        return redis.opsForValue().get(key(id))
                .map(this::decode)
                // Redis lỗi hoặc dữ liệu hỏng: coi như miss và đọc DB. Redis sập thì hệ thống chậm đi chứ không chết.
                .onErrorResume(e -> {
                    log.warn("Đọc Redis lỗi với khảo sát {}, chuyển sang MongoDB: {}", id, e.toString());
                    return Mono.empty();
                })
                .switchIfEmpty(Mono.defer(() -> loadFromMongo(id)));
    }

    private Mono<Optional<Survey>> loadFromMongo(String id) {
        return mongo.findById(id, Survey.class)
                .map(Optional::of)
                .defaultIfEmpty(Optional.empty())
                .flatMap(found -> writeToRedis(id, found).thenReturn(found));
    }

    private Mono<Void> writeToRedis(String id, Optional<Survey> survey) {
        String value = survey.map(this::encode).orElse(NOT_FOUND);
        Duration ttl = survey.isPresent() ? withJitter(props.redisTtl()) : props.notFoundTtl();
        return redis.opsForValue().set(key(id), value, ttl)
                .then()
                .onErrorResume(e -> {
                    log.warn("Ghi Redis lỗi với khảo sát {}: {}", id, e.toString());
                    return Mono.empty();
                });
    }

    /** TTL cộng thêm 0..10% ngẫu nhiên, để các key nạp cùng lúc không hết hạn cùng lúc. */
    private static Duration withJitter(Duration ttl) {
        return ttl.plusMillis(ThreadLocalRandom.current().nextLong(ttl.toMillis() / 10 + 1));
    }

    private Optional<Survey> decode(String value) {
        if (NOT_FOUND.equals(value)) {
            return Optional.empty();
        }
        try {
            return Optional.of(json.readValue(value, Survey.class));
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Dữ liệu cache hỏng", e);
        }
    }

    private String encode(Survey survey) {
        try {
            return json.writeValueAsString(survey);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException(e);
        }
    }

    static String key(String id) {
        return "survey:" + id;
    }
}
