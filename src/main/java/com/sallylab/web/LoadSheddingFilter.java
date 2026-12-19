package com.sallylab.web;

import com.sallylab.config.SallyProperties;
import org.springframework.core.Ordered;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.web.server.WebFilter;
import org.springframework.web.server.WebFilterChain;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Lớp bảo vệ NGOÀI CÙNG: giới hạn số request đang xử lý cùng lúc, và cắt request quá lâu.
 *
 * <h2>Vì sao phải chủ động từ chối</h2>
 * Khi tải vượt sức chịu (MongoDB chậm lại, pool kết nối cạn), request mới vẫn được nhận và xếp hàng. Hàng dài ra,
 * độ trễ tăng tới mức client hết kiên nhẫn và gửi lại, tải càng tăng: sập dây chuyền. Trả 503 ngay cho phần vượt
 * ngưỡng thì phần còn lại vẫn được phục vụ nhanh. Từ chối nhanh tốt hơn phục vụ chậm cho tất cả.
 *
 * <h2>Chọn ngưỡng</h2>
 * Theo Little's Law: số request đang xử lý = thông lượng × thời gian xử lý. Ví dụ instance chịu được 2.000 request/s,
 * mỗi request bình thường 50ms, thì lúc khỏe có khoảng 100 request đang xử lý. Ngưỡng đặt gấp vài lần mức đó: vượt
 * ngưỡng nghĩa là request đang bị kẹt, không phải tải tăng bình thường.
 *
 * <p>Thời gian chờ ({@code request-timeout}): client hoặc gateway thường bỏ đi sau vài giây. Xử lý tiếp request mà không
 * ai chờ chỉ tốn tài nguyên.
 */
@Component
public class LoadSheddingFilter implements WebFilter, Ordered {

    private final AtomicInteger inFlight = new AtomicInteger();
    private final int maxInFlight;
    private final Duration requestTimeout;

    public LoadSheddingFilter(SallyProperties props) {
        this.maxInFlight = props.protection().maxInFlight();
        this.requestTimeout = props.protection().requestTimeout();
    }

    @Override
    public int getOrder() {
        return Ordered.HIGHEST_PRECEDENCE;
    }

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, WebFilterChain chain) {
        if (exchange.getRequest().getPath().value().startsWith("/actuator")) {
            return chain.filter(exchange);   // health check phải luôn trả lời được, kể cả lúc quá tải
        }
        if (inFlight.incrementAndGet() > maxInFlight) {
            inFlight.decrementAndGet();
            return reject(exchange, "overload");
        }
        return chain.filter(exchange)
                .timeout(requestTimeout)
                .onErrorResume(TimeoutException.class, e -> exchange.getResponse().isCommitted()
                        ? Mono.error(e)
                        : reject(exchange, "timeout"))
                .doFinally(signal -> inFlight.decrementAndGet());
    }

    /** Số request đang xử lý (để theo dõi và test). */
    public int inFlight() {
        return inFlight.get();
    }

    private static Mono<Void> reject(ServerWebExchange exchange, String reason) {
        exchange.getResponse().setStatusCode(HttpStatus.SERVICE_UNAVAILABLE);
        exchange.getResponse().getHeaders().set(HttpHeaders.RETRY_AFTER, "1");
        exchange.getResponse().getHeaders().set("X-Rejected-Reason", reason);   // overload | timeout: để phân biệt khi xem log, dashboard
        return exchange.getResponse().setComplete();
    }
}
