package com.sallylab;

import com.sallylab.cache.LocalCache;
import com.sallylab.cache.LocalCaches;
import com.sallylab.config.SallyProperties.Cache.Spec;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Unit test cho bean cache dùng chung (không cần Spring, không cần Docker). */
class LocalCachesTest {

    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private final LocalCaches caches = new LocalCaches(Map.of(
            "things", new Spec(Duration.ofMinutes(1), 100),
            "no-limit", new Spec(Duration.ofMinutes(1), 0)), registry);

    @Test
    void concurrentMisses_forTheSameKey_callTheLoaderOnce() {
        LocalCache<String, String> cache = caches.get("things");
        AtomicInteger loads = new AtomicInteger();
        // Loader chậm: mọi request đến trong lúc đang tải phải chờ chung, không tải lại.
        Mono<String> slowLoad = Mono.fromCallable(() -> "v" + loads.incrementAndGet()).delayElement(Duration.ofMillis(200));

        var values = Flux.range(0, 100)
                .flatMap(i -> cache.get("k", key -> slowLoad))
                .collectList().block();

        assertThat(loads.get()).isEqualTo(1);
        assertThat(values).hasSize(100).containsOnly("v1");
    }

    @Test
    void emptyResult_isCachedToo() {
        LocalCache<String, String> cache = caches.get("things");
        AtomicInteger loads = new AtomicInteger();

        for (int i = 0; i < 5; i++) {
            assertThat(cache.get("missing", key -> Mono.<String>empty().doOnSubscribe(s -> loads.incrementAndGet()))
                    .block()).isNull();
        }
        assertThat(loads.get()).isEqualTo(1);
    }

    @Test
    void failedLoad_isNotCached() {
        LocalCache<String, String> cache = caches.get("things");

        assertThatThrownBy(() -> cache.get("flaky", key -> Mono.<String>error(new IllegalStateException("DB lỗi"))).block())
                .hasMessageContaining("DB lỗi");
        assertThat(cache.get("flaky", key -> Mono.just("ok")).block()).isEqualTo("ok");
    }

    @Test
    void putGetIfPresentAndEvict() {
        LocalCache<String, Boolean> flags = caches.get("things");
        assertThat(flags.getIfPresent("s1")).isEmpty();

        flags.put("s1", Boolean.TRUE);
        assertThat(flags.getIfPresent("s1")).contains(Boolean.TRUE);

        flags.evict("s1");
        assertThat(flags.getIfPresent("s1")).isEmpty();
    }

    @Test
    void sameName_returnsTheSameCache_andUnknownOrUnboundedNamesFailFast() {
        assertThat(caches.<String, String>get("things")).isSameAs(caches.<String, String>get("things"));
        assertThatThrownBy(() -> caches.get("typo")).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> caches.get("no-limit")).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void everyCache_publishesMetrics_taggedWithItsName() {
        LocalCache<String, String> cache = caches.get("things");
        cache.get("k", key -> Mono.just("v")).block();   // trượt
        cache.get("k", key -> Mono.just("v")).block();   // trúng

        assertThat(registry.get("cache.gets").tag("cache", "things").tag("result", "hit").functionCounter().count())
                .isEqualTo(1);
        assertThat(registry.get("cache.gets").tag("cache", "things").tag("result", "miss").functionCounter().count())
                .isEqualTo(1);
    }
}
