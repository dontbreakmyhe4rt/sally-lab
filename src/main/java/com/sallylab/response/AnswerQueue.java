package com.sallylab.response;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sallylab.config.AutosaveProperties;
import org.springframework.data.domain.Range;
import org.springframework.data.redis.connection.Limit;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ResponseStatusException;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.time.Instant;
import java.util.Map;

/**
 * Hàng đợi câu trả lời trên Redis Stream (chế độ autosave {@code buffered}). Đây là thứ DUY NHẤT trên Redis ở đường ghi:
 * không có bản nháp. Lưu một câu = một lệnh {@code XADD}, trả lời ngay; {@link AnswerStreamConsumer} gom thành bulkWrite.
 *
 * <h2>Vì sao không cần bản nháp</h2>
 * <ul>
 *   <li><b>Thứ tự, đã nộp, hết giờ:</b> kiểm tra trong câu update của consumer ({@link AnswerWrites}): seq mới hơn,
 *       {@code IN_PROGRESS}, {@code deadline > at − grace} với {@code at} là giờ server lúc NHẬN request. Request lạc
 *       (cũ hơn, sau khi nộp, sau giờ) vẫn nhận 200 nhưng bị bỏ khi ghi. Giao diện đã khóa khi nộp hoặc hết giờ nên
 *       việc này hiếm và vô hại.</li>
 *   <li><b>Tải lại trang:</b> đọc MongoDB. Consumer thường chậm vài chục mili giây; client vốn giữ toàn bộ câu trả lời
 *       (để gửi lúc nộp) nên tự gộp phần của mình.</li>
 *   <li><b>Lúc nộp:</b> chờ hàng đợi ghi xong mọi câu nhận TRƯỚC lúc nộp ({@link #awaitWrittenUpTo}), rồi đọc MongoDB và
 *       đối chiếu với bản sao của client.</li>
 * </ul>
 *
 * <h2>Biết hàng đợi đã ghi xong tới đâu, không cần lưu gì thêm</h2>
 * Consumer xóa bản ghi khỏi stream ngay khi đã ghi MongoDB (hoặc đã chuyển sang dead-letter). ID của bản ghi trong Redis
 * Stream bắt đầu bằng thời điểm Redis nhận nó (mili giây). Vậy "mọi câu nhận trước thời điểm t đã được ghi" tương đương
 * "stream không còn bản ghi nào có ID ≤ t": một lệnh {@code XRANGE stream - t COUNT 1}. Bình thường consumer chỉ chậm vài
 * chục mili giây nên điều kiện đúng ngay lần hỏi đầu.
 *
 * <p>Đánh đổi: stream dùng chung cho mọi người, nên khi consumer bị dồn việc thì người nộp chờ cả phần của người khác (bằng
 * đúng độ trễ của consumer). Một bản ghi treo (consumer chết, chờ reclaim) chặn tối đa {@code reclaim-min-idle}.
 * ID do đồng hồ Redis đặt, mốc t do đồng hồ ứng dụng: cần đồng bộ giờ (NTP). Lệch vài mili giây thì câu của chính người
 * nộp vẫn có trong bản sao của client.
 */
@Component
public class AnswerQueue {

    private static final Duration POLL = Duration.ofMillis(50);

    private final ReactiveStringRedisTemplate redis;
    private final ObjectMapper json;
    private final AutosaveProperties props;

    public AnswerQueue(ReactiveStringRedisTemplate redis, ObjectMapper json, AutosaveProperties props) {
        this.redis = redis;
        this.json = json;
        this.props = props;
    }

    /** Đẩy một câu vào hàng đợi: một lệnh XADD. */
    Mono<Void> enqueue(AnswerUpdate update) {
        return Mono.fromCallable(() -> json.writeValueAsString(update.value()))
                .flatMap(value -> redis.opsForStream().add(props.stream(), Map.of(
                        "rid", update.responseId(),
                        "qid", update.questionId(),
                        "seq", String.valueOf(update.seq()),
                        "v", value,
                        "t", String.valueOf(update.at().toEpochMilli()))))
                .then();
    }

    /** true nếu mọi câu Redis nhận tới thời điểm {@code t} đã được ghi xuống MongoDB (hoặc đã vào dead-letter). */
    Mono<Boolean> writtenUpTo(Instant t) {
        Range<String> upToT = Range.leftUnbounded(Range.Bound.inclusive(String.valueOf(t.toEpochMilli())));
        return redis.opsForStream().range(props.stream(), upToT, Limit.limit().count(1))
                .hasElements()
                .map(any -> !any);
    }

    /**
     * Chờ tới khi {@link #writtenUpTo} đúng, hỏi lại mỗi 50ms, tối đa {@code sally.autosave.submit-wait}. Quá thời gian
     * (consumer bị dồn việc hoặc MongoDB chậm): 503, client thử lại trong khoảng grace.
     */
    Mono<Void> awaitWrittenUpTo(Instant t) {
        return Mono.defer(() -> writtenUpTo(t))
                .filter(Boolean::booleanValue)
                .repeatWhenEmpty(attempts -> attempts.delayElements(POLL))
                .timeout(props.submitWait(), Mono.error(() -> new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE,
                        "Câu trả lời đang được ghi, hãy nộp lại sau giây lát")))
                .then();
    }

    Object fromJson(String value) {
        try {
            return json.readValue(value, Object.class);
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException("Giá trị câu trả lời hỏng: " + value, e);
        }
    }
}
