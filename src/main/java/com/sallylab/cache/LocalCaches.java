package com.sallylab.cache;

import com.github.benmanes.caffeine.cache.AsyncCache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.sallylab.config.SallyProperties;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tags;
import io.micrometer.core.instrument.binder.cache.CaffeineCacheMetrics;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Bean DUY NHẤT tạo cache trong JVM cho toàn ứng dụng. Mọi cache khai báo theo tên trong {@code application.yml}:
 *
 * <pre>
 * sally:
 *   cache:
 *     specs:
 *       surveys:         { ttl: 5s,  max-size: 10000 }
 *       reward-sold-out: { ttl: 10s, max-size: 10000 }
 * </pre>
 *
 * Dùng: {@code LocalCache<String, Survey> cache = caches.get("surveys");}
 *
 * <h2>Vì sao gom về một chỗ</h2>
 * <ul>
 *   <li><b>Cấu hình một nơi:</b> TTL và kích thước của mọi cache nằm cạnh nhau trong một file, không rải trong code.</li>
 *   <li><b>Mọi cache đều có giới hạn:</b> không ai tạo được cache không có {@code maximumSize}, thứ làm đầy heap khi
 *       bị gọi với key rác.</li>
 *   <li><b>Đo được:</b> mọi cache tự đăng ký metrics ({@code cache.gets}, {@code cache.evictions}, {@code cache.size}...
 *       gắn tag {@code cache=<tên>}), xem ở {@code /actuator/metrics/cache.gets?tag=cache:surveys}. Tỉ lệ trúng cache là
 *       con số đầu tiên cần xem khi DB bỗng tăng tải.</li>
 *   <li><b>Gộp tải, cache kết quả rỗng, không cache lỗi:</b> viết một lần trong {@link LocalCache}.</li>
 *   <li><b>Sai tên thì lỗi ngay lúc khởi động</b> (bean gọi {@code get} trong constructor), không lỗi lúc đang chạy.</li>
 * </ul>
 *
 * <h2>Vì sao không dùng Spring {@code CaffeineCacheManager} + {@code @Cacheable}</h2>
 * Với Mono, {@code @Cacheable} cần chế độ async và có ngữ nghĩa riêng cho kết quả rỗng; gộp tải và hủy request khi
 * client ngắt kết nối nằm trong proxy, khó thấy và khó test. Ở đây mọi thứ là code thường, đọc được và kiểm soát được.
 */
@Component
public class LocalCaches {

    private final Map<String, SallyProperties.Cache.Spec> specs;
    private final MeterRegistry registry;
    private final Map<String, LocalCache<?, ?>> created = new ConcurrentHashMap<>();

    @Autowired
    public LocalCaches(SallyProperties props, ObjectProvider<MeterRegistry> registry) {
        this(props.cache().specs(), registry.getIfAvailable());
    }

    /** Cho test: cấu hình trực tiếp, {@code registry} có thể null (không đo). */
    public LocalCaches(Map<String, SallyProperties.Cache.Spec> specs, MeterRegistry registry) {
        this.specs = specs == null ? Map.of() : Map.copyOf(specs);
        this.registry = registry;
    }

    /**
     * Cache theo tên. Gọi nhiều lần cùng tên trả về CÙNG một cache.
     *
     * @throws IllegalStateException nếu tên chưa khai báo trong {@code sally.cache.specs}
     */
    @SuppressWarnings("unchecked")
    public <K, V> LocalCache<K, V> get(String name) {
        return (LocalCache<K, V>) created.computeIfAbsent(name, this::create);
    }

    private LocalCache<Object, Object> create(String name) {
        SallyProperties.Cache.Spec spec = Optional.ofNullable(specs.get(name)).orElseThrow(() ->
                new IllegalStateException("Chưa khai báo cache '" + name + "' trong sally.cache.specs"));
        if (spec.ttl() == null || spec.maxSize() <= 0) {
            throw new IllegalStateException("Cache '" + name + "' cần ttl và max-size > 0");
        }
        AsyncCache<Object, Optional<Object>> cache = Caffeine.newBuilder()
                .expireAfterWrite(spec.ttl())
                .maximumSize(spec.maxSize())
                .recordStats()
                .buildAsync();
        if (registry != null) {
            new CaffeineCacheMetrics<>(cache.synchronous(), name, Tags.empty()).bindTo(registry);
        }
        return new LocalCache<>(name, cache);
    }
}
