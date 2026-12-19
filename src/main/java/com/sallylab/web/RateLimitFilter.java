package com.sallylab.web;

import com.sallylab.config.ProtectionProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.Ordered;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.web.server.WebFilter;
import org.springframework.web.server.WebFilterChain;
import reactor.core.publisher.Mono;

import java.util.List;

/**
 * Giới hạn tốc độ GHI của MỖI người dùng (token bucket trên Redis), cho các API POST/PUT dưới {@code /surveys/}, trừ nộp bài.
 *
 * <h2>Vì sao cần</h2>
 * Một người thật chọn đáp án vài lần mỗi giây là cùng. Script hay bot gửi hàng nghìn lần mỗi giây làm sai số liệu
 * và chiếm sức ghi của mọi người khác. Giới hạn theo người dùng để một người không làm chậm cả hệ thống.
 *
 * <h2>Token bucket</h2>
 * Mỗi người có một xô chứa tối đa {@code capacity} token, được nạp {@code refill-per-second} token mỗi giây. Mỗi request
 * lấy một token; hết token thì 429 kèm {@code Retry-After}. Cho phép dồn ngắn (bấm nhanh vài câu liên tiếp) nhưng
 * giữ tốc độ trung bình. So với cửa sổ cố định (đếm theo từng giây): không bị dồn gấp đôi ở ranh giới hai cửa sổ.
 *
 * <p>Tính toán nằm trong một script Lua (đọc, nạp, trừ, ghi nguyên khối) và lấy giờ từ Redis ({@code TIME}), không
 * lấy giờ của từng instance: đồng hồ các máy có thể lệch nhau.
 *
 * <h2>Redis lỗi thì CHO QUA (fail-open)</h2>
 * Rate limit là lớp bảo vệ phụ. Redis chậm hay sập mà chặn hết thì người dùng thật cũng không lưu được bài. Lớp
 * {@link LoadSheddingFilter} vẫn bảo vệ instance khi đó. (API thanh toán, đăng nhập thì thường chọn ngược lại.)
 */
@Component
public class RateLimitFilter implements WebFilter, Ordered {

    private static final Logger log = LoggerFactory.getLogger(RateLimitFilter.class);

    /** KEYS: xô của người dùng. ARGV: capacity, refillPerSecond. Trả về 0 nếu cho qua, ngược lại số ms cần chờ. */
    private static final RedisScript<Long> TAKE_TOKEN = RedisScript.of("""
            local capacity = tonumber(ARGV[1])
            local rate = tonumber(ARGV[2])
            local time = redis.call('TIME')
            local now = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)
            local bucket = redis.call('HMGET', KEYS[1], 'tokens', 'ts')
            local tokens = tonumber(bucket[1]) or capacity
            local ts = tonumber(bucket[2]) or now
            tokens = math.min(capacity, tokens + math.max(0, now - ts) * rate / 1000)
            local wait = 0
            if tokens >= 1 then
              tokens = tokens - 1
            else
              wait = math.ceil((1 - tokens) * 1000 / rate)
            end
            redis.call('HSET', KEYS[1], 'tokens', tostring(tokens), 'ts', tostring(now))
            redis.call('PEXPIRE', KEYS[1], math.ceil(capacity * 1000 / rate) + 1000)
            return wait
            """, Long.class);

    private final ReactiveStringRedisTemplate redis;
    private final ProtectionProperties.RateLimit props;

    public RateLimitFilter(ReactiveStringRedisTemplate redis, ProtectionProperties props) {
        this.redis = redis;
        this.props = props.rateLimit();
    }

    @Override
    public int getOrder() {
        return Ordered.HIGHEST_PRECEDENCE + 10;   // sau LoadSheddingFilter
    }

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, WebFilterChain chain) {
        String userId = exchange.getRequest().getHeaders().getFirst(UserIds.HEADER);
        if (!props.enabled() || !isLimitedWrite(exchange) || !UserIds.isValid(userId)) {
            return chain.filter(exchange);
        }
        return redis.execute(TAKE_TOKEN, List.of("rl:" + userId),
                        List.of(String.valueOf(props.capacity()), String.valueOf(props.refillPerSecond())))
                .next()
                .timeout(props.redisTimeout())
                .onErrorResume(e -> {
                    log.debug("Rate limit không gọi được Redis, cho qua: {}", e.toString());
                    return Mono.just(0L);
                })
                .defaultIfEmpty(0L)
                .flatMap(waitMillis -> waitMillis == 0 ? chain.filter(exchange) : reject(exchange, waitMillis));
    }

    /**
     * POST/PUT dưới {@code /surveys/}, TRỪ nộp bài: sát giờ người dùng lưu liên tục và có thể hết token đúng lúc client tự
     * nộp. Chặn nộp bài lúc đó là mất bài; nộp bài đã idempotent và chỉ đổi trạng thái được một lần, nên không cần
     * giới hạn. Đợt nộp dồn lúc hết giờ do LoadSheddingFilter (503 + client thử lại trong grace) lo.
     */
    private static boolean isLimitedWrite(ServerWebExchange exchange) {
        HttpMethod method = exchange.getRequest().getMethod();
        String path = exchange.getRequest().getPath().value();
        return (HttpMethod.POST.equals(method) || HttpMethod.PUT.equals(method))
                && path.startsWith("/surveys/")
                && !path.endsWith("/submit");
    }

    private static Mono<Void> reject(ServerWebExchange exchange, long waitMillis) {
        exchange.getResponse().setStatusCode(HttpStatus.TOO_MANY_REQUESTS);
        exchange.getResponse().getHeaders().set(HttpHeaders.RETRY_AFTER, String.valueOf(Math.max(1, (waitMillis + 999) / 1000)));
        return exchange.getResponse().setComplete();
    }
}
