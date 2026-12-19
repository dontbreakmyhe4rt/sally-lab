package com.sallylab.cache;

import com.github.benmanes.caffeine.cache.AsyncCache;
import reactor.core.publisher.Mono;

import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;

/**
 * Một cache trong JVM (Caffeine), dùng cho code reactive. Lấy từ {@link LocalCaches}, không tự tạo.
 *
 * <p>Ba hành vi mọi nơi dùng cache đều cần, viết một lần ở đây:
 * <ul>
 *   <li><b>Gộp tải cùng key (chống stampede):</b> nhiều request cùng key lúc cache trống chỉ gọi loader MỘT lần, các
 *       request còn lại chờ chung một future.</li>
 *   <li><b>Cache cả kết quả rỗng (chống penetration):</b> loader trả {@code Mono.empty()} thì "không có" cũng được nhớ
 *       tới hết TTL, gọi lại key rác không xuống DB nữa. (Giá trị lưu là Optional vì Caffeine không lưu null.)</li>
 *   <li><b>Không cache lỗi:</b> loader lỗi thì Caffeine bỏ future đó, lần gọi sau tải lại.</li>
 * </ul>
 *
 * @param <K> kiểu key
 * @param <V> kiểu giá trị
 */
public final class LocalCache<K, V> {

    private final String name;
    private final AsyncCache<K, Optional<V>> cache;

    LocalCache(String name, AsyncCache<K, Optional<V>> cache) {
        this.name = name;
        this.cache = cache;
    }

    public String name() {
        return name;
    }

    /**
     * Lấy từ cache; chưa có thì gọi {@code loader} (gộp với các request đang tải cùng key).
     *
     * @return rỗng nếu loader trả rỗng (và kết quả rỗng đó cũng được cache)
     */
    public Mono<V> get(K key, Function<? super K, Mono<V>> loader) {
        // suppressCancel = true: future được CHIA SẺ giữa các request đang chờ cùng key. Một client ngắt kết nối không
        // được hủy future, nếu không các request khác đang chờ chung sẽ lỗi theo.
        return Mono.fromFuture(() -> cache.get(key, (k, executor) -> loader.apply(k)
                                .map(Optional::of)
                                .defaultIfEmpty(Optional.empty())
                                .toFuture()), true)
                .mapNotNull(found -> found.orElse(null));
    }

    /**
     * Đọc nhanh, KHÔNG tải: chỉ trả giá trị đã nằm sẵn trong cache và đã tải xong. Dùng cho cờ kiểu "đã hết suất":
     * kiểm tra trước khi làm việc đắt, không chờ, không gọi đi đâu.
     */
    public Optional<V> getIfPresent(K key) {
        CompletableFuture<Optional<V>> future = cache.getIfPresent(key);
        if (future == null || !future.isDone() || future.isCompletedExceptionally()) {
            return Optional.empty();
        }
        return future.join();
    }

    /** Ghi thẳng một giá trị vào cache (ví dụ cờ "hết suất" vừa biết được). */
    public void put(K key, V value) {
        cache.put(key, CompletableFuture.completedFuture(Optional.of(value)));
    }

    /** Bỏ một key khỏi cache của instance NÀY. Các instance khác không biết: chúng tự làm mới khi hết TTL. */
    public void evict(K key) {
        cache.synchronous().invalidate(key);
    }

    /** Số phần tử ước lượng, để theo dõi và test. */
    public long estimatedSize() {
        return cache.synchronous().estimatedSize();
    }
}
