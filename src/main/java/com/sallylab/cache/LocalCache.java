package com.sallylab.cache;

import com.github.benmanes.caffeine.cache.AsyncCache;
import com.github.benmanes.caffeine.cache.Caffeine;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tags;
import io.micrometer.core.instrument.binder.cache.CaffeineCacheMetrics;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.Optional;
import java.util.function.Function;

/**
 * Cache trong JVM (Caffeine) cho code reactive. Tách riêng vì đây là chỗ dễ viết sai nhất:
 * <ul>
 *   <li><b>Gộp tải cùng key (chống stampede):</b> nhiều request cùng key lúc cache trống chỉ gọi loader MỘT lần, các
 *       request còn lại chờ chung một future.</li>
 *   <li><b>Cache cả kết quả rỗng (chống penetration):</b> loader trả {@code Mono.empty()} thì "không có" cũng được nhớ
 *       tới hết TTL. Giá trị lưu là Optional vì Caffeine không lưu null.</li>
 *   <li><b>Không cache lỗi:</b> loader lỗi thì Caffeine bỏ future đó, lần gọi sau tải lại.</li>
 *   <li><b>Có metrics:</b> {@code cache.gets{cache=<tên>, result=hit|miss}}, xem ở {@code /actuator/metrics/cache.gets}.</li>
 * </ul>
 */
public final class LocalCache<K, V> {

    private final AsyncCache<K, Optional<V>> cache;

    private LocalCache(AsyncCache<K, Optional<V>> cache) {
        this.cache = cache;
    }

    /** @param registry null thì không đo (ví dụ trong unit test) */
    public static <K, V> LocalCache<K, V> of(String name, Duration ttl, long maxSize, MeterRegistry registry) {
        AsyncCache<K, Optional<V>> cache = Caffeine.newBuilder()
                .expireAfterWrite(ttl)
                .maximumSize(maxSize)
                .recordStats()
                .buildAsync();
        if (registry != null) {
            new CaffeineCacheMetrics<>(cache.synchronous(), name, Tags.empty()).bindTo(registry);
        }
        return new LocalCache<>(cache);
    }

    /** Lấy từ cache; chưa có thì gọi {@code loader}. Rỗng nếu loader trả rỗng (và kết quả rỗng đó cũng được cache). */
    public Mono<V> get(K key, Function<? super K, Mono<V>> loader) {
        // suppressCancel = true: future được CHIA SẺ giữa các request đang chờ cùng key. Một client ngắt kết nối không
        // được hủy future, nếu không các request khác đang chờ chung sẽ lỗi theo.
        return Mono.fromFuture(() -> cache.get(key, (k, executor) -> loader.apply(k)
                                .map(Optional::of)
                                .defaultIfEmpty(Optional.empty())
                                .toFuture()), true)
                .mapNotNull(found -> found.orElse(null));
    }

    /** Bỏ một key khỏi cache của instance NÀY. Các instance khác tự làm mới khi hết TTL. */
    public void evict(K key) {
        cache.synchronous().invalidate(key);
    }
}
