package com.sallylab;

import com.sallylab.config.SallyProperties;
import com.sallylab.web.LoadSheddingFilter;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.web.server.MockServerWebExchange;
import org.springframework.web.server.WebFilterChain;
import reactor.core.Disposable;
import reactor.core.publisher.Mono;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/** #3 Load shedding và cắt request quá lâu. Test đơn vị, không cần Spring hay Docker. */
class LoadSheddingFilterTest {

    private static final WebFilterChain STUCK = exchange -> Mono.never();     // request bị kẹt (DB treo)
    private static final WebFilterChain FAST = exchange -> Mono.empty();

    @Test
    void requestsOverTheLimit_areRejectedImmediately_andCapacityComesBackWhenRequestsFinish() {
        LoadSheddingFilter filter = filter(2, Duration.ofSeconds(30));
        Disposable first = filter.filter(exchange("/surveys/s1"), STUCK).subscribe();
        Disposable second = filter.filter(exchange("/surveys/s1"), STUCK).subscribe();
        assertThat(filter.inFlight()).isEqualTo(2);

        MockServerWebExchange third = exchange("/surveys/s1");
        filter.filter(third, STUCK).block(Duration.ofSeconds(1));   // không chờ: trả lời ngay
        assertThat(third.getResponse().getStatusCode()).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
        assertThat(third.getResponse().getHeaders().getFirst("Retry-After")).isEqualTo("1");
        assertThat(third.getResponse().getHeaders().getFirst("X-Rejected-Reason")).isEqualTo("overload");

        first.dispose();   // một request kết thúc (client ngắt kết nối)
        assertThat(filter.inFlight()).isEqualTo(1);
        MockServerWebExchange fourth = exchange("/surveys/s1");
        filter.filter(fourth, FAST).block(Duration.ofSeconds(1));
        assertThat(fourth.getResponse().getStatusCode()).isNotEqualTo(HttpStatus.SERVICE_UNAVAILABLE);

        second.dispose();
        assertThat(filter.inFlight()).isZero();
    }

    @Test
    void slowRequest_isCutAtTheTimeout_andReleasesItsSlot() {
        LoadSheddingFilter filter = filter(10, Duration.ofMillis(100));
        MockServerWebExchange slow = exchange("/surveys/s1");

        filter.filter(slow, STUCK).block(Duration.ofSeconds(2));

        assertThat(slow.getResponse().getStatusCode()).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
        assertThat(slow.getResponse().getHeaders().getFirst("X-Rejected-Reason")).isEqualTo("timeout");
        // doFinally chạy SAU khi tín hiệu hoàn tất đã chuyển xuống (trên luồng timer), nên chờ một chút.
        await().atMost(Duration.ofSeconds(1)).until(() -> filter.inFlight() == 0);
    }

    @Test
    void healthCheck_isNeverShed() {
        LoadSheddingFilter filter = filter(0, Duration.ofSeconds(1));
        MockServerWebExchange health = exchange("/actuator/health");

        filter.filter(health, FAST).block(Duration.ofSeconds(1));

        assertThat(health.getResponse().getStatusCode()).isNotEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
    }

    private static LoadSheddingFilter filter(int maxInFlight, Duration timeout) {
        return new LoadSheddingFilter(new SallyProperties(null, null, null, null,
                new SallyProperties.Protection(maxInFlight, timeout, null)));
    }

    private static MockServerWebExchange exchange(String path) {
        return MockServerWebExchange.from(MockServerHttpRequest.get(path));
    }
}
