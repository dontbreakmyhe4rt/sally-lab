package com.sallylab;

import com.sallylab.cache.LocalCache;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Unit test cho helper cache trong JVM (không cần Spring, không cần Docker). */
class LocalCacheTest {

    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private final LocalCache<String, String> cache = LocalCache.of("things", Duration.ofMinutes(1), 100, registry);

    @Test
    void concurrentMisses_forTheSameKey_callTheLoaderOnce() {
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
        AtomicInteger loads = new AtomicInteger();

        for (int i = 0; i < 5; i++) {
            assertThat(cache.get("missing", key -> Mono.<String>empty().doOnSubscribe(s -> loads.incrementAndGet()))
                    .block()).isNull();
        }
        assertThat(loads.get()).isEqualTo(1);
    }

    @Test
    void failedLoad_isNotCached() {
        assertThatThrownBy(() -> cache.get("flaky", key -> Mono.<String>error(new IllegalStateException("DB lỗi"))).block())
                .hasMessageContaining("DB lỗi");
        assertThat(cache.get("flaky", key -> Mono.just("ok")).block()).isEqualTo("ok");
    }

    @Test
    void evict_forcesTheNextGetToLoadAgain() {
        AtomicInteger loads = new AtomicInteger();
        cache.get("k", key -> Mono.fromCallable(() -> "v" + loads.incrementAndGet())).block();

        cache.evict("k");

        assertThat(cache.get("k", key -> Mono.fromCallable(() -> "v" + loads.incrementAndGet())).block()).isEqualTo("v2");
    }

    @Test
    void hitsAndMisses_arePublishedAsMetrics() {
        cache.get("k", key -> Mono.just("v")).block();   // trượt
        cache.get("k", key -> Mono.just("v")).block();   // trúng

        assertThat(registry.get("cache.gets").tag("cache", "things").tag("result", "hit").functionCounter().count())
                .isEqualTo(1);
        assertThat(registry.get("cache.gets").tag("cache", "things").tag("result", "miss").functionCounter().count())
                .isEqualTo(1);
    }
}
