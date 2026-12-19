package com.sallylab.response;

import com.sallylab.config.SallyProperties;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.data.domain.Range;
import org.springframework.data.redis.connection.stream.Consumer;
import org.springframework.data.redis.connection.stream.MapRecord;
import org.springframework.data.redis.connection.stream.PendingMessage;
import org.springframework.data.redis.connection.stream.ReadOffset;
import org.springframework.data.redis.connection.stream.RecordId;
import org.springframework.data.redis.connection.stream.StreamOffset;
import org.springframework.data.redis.connection.stream.StreamReadOptions;
import org.springframework.data.redis.connection.stream.StreamRecords;
import org.springframework.data.redis.core.ReactiveStreamOperations;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import reactor.core.Disposable;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * Đọc stream câu trả lời (chế độ {@code buffered}), gom thành lô, ghi MongoDB bằng MỘT bulkWrite.
 *
 * <h2>Vì sao gom ghi làm tăng sức chịu tải</h2>
 * 5.000 lần lưu/giây ghi thẳng = 5.000 lượt gửi qua mạng, 5.000 lần MongoDB xử lý và ghi nhật ký. Gom 500 câu một lô
 * còn khoảng 10 lần bulkWrite/giây; người dùng đổi ý nhiều lần trong một lô thì chỉ còn một lệnh. Đổi lại: MongoDB có
 * dữ liệu chậm hơn vài chục mili giây (bản nháp trên Redis che khoảng trễ đó, xem {@link AnswerDraft}).
 *
 * <h2>Không mất, không ghi sai</h2>
 * <ul>
 *   <li><b>Consumer group:</b> nhiều instance cùng đọc, mỗi bản ghi chỉ giao cho một consumer.</li>
 *   <li><b>Ghi xong mới xác nhận</b> (XACK) rồi xóa (XDEL). Ghi lỗi hay instance chết giữa chừng thì bản ghi còn trong
 *       danh sách chờ (pending), {@link #reclaim} giao lại sau {@code reclaim-min-idle}.</li>
 *   <li><b>Ghi lại không sai:</b> điều kiện seq trong {@link AnswerWrites} làm mọi lần ghi idempotent.</li>
 *   <li><b>Bản ghi độc</b> (giao quá {@code max-deliveries} lần vẫn lỗi) chuyển sang stream dead-letter để người xử lý,
 *       không chặn cả hàng đợi.</li>
 * </ul>
 *
 * <h2>Vì sao không dùng XREADGROUP BLOCK</h2>
 * Lettuce dùng chung MỘT kết nối cho mọi lệnh của ứng dụng. Lệnh BLOCK giữ kết nối đó, các lệnh khác (cache, bộ đếm)
 * phải chờ theo. Ở đây đọc không chặn: có dữ liệu thì đọc tiếp ngay, stream rỗng thì nghỉ {@code idle-delay} rồi đọc lại.
 */
@Component
public class AnswerStreamConsumer {

    private static final Logger log = LoggerFactory.getLogger(AnswerStreamConsumer.class);

    /** Tạo consumer group (và stream nếu chưa có). Group đã tồn tại thì bỏ qua. */
    private static final RedisScript<Long> CREATE_GROUP = RedisScript.of("""
            local ok = pcall(redis.call, 'XGROUP', 'CREATE', KEYS[1], ARGV[1], '0', 'MKSTREAM')
            if ok then return 1 end
            return 0
            """, Long.class);

    private final ReactiveStringRedisTemplate redis;
    private final ReactiveStreamOperations<String, String, String> streams;
    private final AnswerWrites writes;
    private final AnswerDraft draft;
    private final SallyProperties.Autosave props;
    /** Tên consumer: mỗi instance một tên. Instance khởi động lại có tên mới, bản ghi dở của tên cũ được reclaim. */
    private final String consumerName = "consumer-" + UUID.randomUUID().toString().substring(0, 8);
    private Disposable loop;

    public AnswerStreamConsumer(ReactiveStringRedisTemplate redis, AnswerWrites writes, AnswerDraft draft,
                                SallyProperties props) {
        this.redis = redis;
        this.streams = redis.opsForStream();
        this.writes = writes;
        this.draft = draft;
        this.props = props.autosave();
    }

    @EventListener(ApplicationReadyEvent.class)
    public void start() {
        if (!props.buffered()) {
            return;
        }
        loop = ensureGroup()
                .then(Mono.defer(this::pollOnce))
                .flatMap(count -> count > 0 ? Mono.just(count) : Mono.delay(props.idleDelay()).thenReturn(0))
                .onErrorResume(e -> {
                    log.warn("Đọc stream câu trả lời lỗi, thử lại: {}", e.toString());
                    return Mono.delay(props.idleDelay().multipliedBy(20)).thenReturn(0);
                })
                .repeat()
                .subscribe();
    }

    @PreDestroy
    void stop() {
        if (loop != null) {
            loop.dispose();
        }
    }

    /**
     * Group được tạo lại ở mỗi vòng: rẻ (lệnh trả lỗi BUSYGROUP ngay), và tự phục hồi nếu Redis mất dữ liệu làm mất
     * group (đọc sẽ lỗi NOGROUP).
     */
    private Mono<Void> ensureGroup() {
        return redis.execute(CREATE_GROUP, List.of(props.stream()), List.of(props.group())).then();
    }

    /** Đọc một lô bản ghi MỚI (chưa giao cho ai), ghi MongoDB, xác nhận. Trả về số bản ghi đã xử lý. */
    @SuppressWarnings("unchecked")
    private Mono<Integer> pollOnce() {
        return streams.read(Consumer.from(props.group(), consumerName),
                        StreamReadOptions.empty().count(props.batchSize()),
                        StreamOffset.create(props.stream(), ReadOffset.lastConsumed()))
                .collectList()
                .flatMap(this::process);
    }

    /**
     * Nhận lại bản ghi đã giao quá lâu mà chưa xác nhận: của instance đã chết, hoặc của chính instance này khi ghi lỗi.
     */
    @Scheduled(fixedDelayString = "${sally.autosave.reclaim-interval-ms}",
               initialDelayString = "${sally.autosave.reclaim-interval-ms}")
    public Mono<Void> reclaim() {
        if (!props.buffered()) {
            return Mono.empty();
        }
        return streams.pending(props.stream(), props.group(), Range.unbounded(), props.batchSize())
                .flatMap(pending -> {
                    Map<RecordId, Long> deliveries = new HashMap<>();
                    for (PendingMessage message : pending) {
                        if (message.getElapsedTimeSinceLastDelivery().compareTo(props.reclaimMinIdle()) >= 0) {
                            deliveries.put(message.getId(), message.getTotalDeliveryCount());
                        }
                    }
                    if (deliveries.isEmpty()) {
                        return Mono.empty();
                    }
                    return streams.claim(props.stream(), props.group(), consumerName, props.reclaimMinIdle(),
                                    deliveries.keySet().toArray(RecordId[]::new))
                            .collectList()
                            .flatMap(records -> {
                                List<MapRecord<String, String, String>> retry = new ArrayList<>();
                                List<MapRecord<String, String, String>> poison = new ArrayList<>();
                                for (MapRecord<String, String, String> record : records) {
                                    long delivered = deliveries.getOrDefault(record.getId(), 0L);
                                    (delivered >= props.maxDeliveries() ? poison : retry).add(record);
                                }
                                return deadLetter(poison).then(process(retry));
                            });
                })
                .then()
                .onErrorResume(e -> {
                    log.warn("Nhận lại bản ghi chờ lỗi: {}", e.toString());
                    return Mono.empty();
                });
    }

    /** Ghi cả lô bằng một bulkWrite, xong mới xác nhận và xóa khỏi stream. Lỗi thì KHÔNG xác nhận: sẽ được giao lại. */
    private Mono<Integer> process(List<MapRecord<String, String, String>> records) {
        if (records.isEmpty()) {
            return Mono.just(0);
        }
        List<AnswerUpdate> updates = new ArrayList<>();
        List<MapRecord<String, String, String>> malformed = new ArrayList<>();
        for (MapRecord<String, String, String> record : records) {
            try {
                updates.add(toUpdate(record.getValue()));
            } catch (RuntimeException e) {
                malformed.add(record);
            }
        }
        RecordId[] ids = records.stream()
                .filter(record -> !malformed.contains(record))
                .map(MapRecord::getId)
                .toArray(RecordId[]::new);
        return deadLetter(malformed)
                .then(writes.applyAll(updates))
                .flatMap(sent -> ids.length == 0 ? Mono.just(sent) : streams.acknowledge(props.stream(), props.group(), ids)
                        .then(streams.delete(props.stream(), ids))
                        .thenReturn(sent))
                .doOnNext(sent -> log.debug("Ghi {} câu trả lời ({} bản ghi stream) bằng một bulkWrite", sent, records.size()))
                .thenReturn(records.size());
    }

    /** Chuyển sang stream dead-letter, rồi xác nhận và xóa khỏi stream chính. */
    private Mono<Void> deadLetter(List<MapRecord<String, String, String>> records) {
        if (records.isEmpty()) {
            return Mono.empty();
        }
        RecordId[] ids = records.stream().map(MapRecord::getId).toArray(RecordId[]::new);
        return Flux.fromIterable(records)
                .concatMap(record -> {
                    log.error("Bản ghi câu trả lời {} không ghi được, chuyển sang {}: {}", record.getId(),
                            props.deadLetterStream(), record.getValue());
                    return streams.add(StreamRecords.newRecord().in(props.deadLetterStream()).ofMap(record.getValue()));
                })
                .then(streams.acknowledge(props.stream(), props.group(), ids))
                .then(streams.delete(props.stream(), ids))
                .then();
    }

    private AnswerUpdate toUpdate(Map<String, String> fields) {
        return new AnswerUpdate(
                require(fields, "rid"),
                require(fields, "qid"),
                draft.fromJson(require(fields, "v")),
                Long.parseLong(require(fields, "seq")),
                Instant.ofEpochMilli(Long.parseLong(require(fields, "t"))));
    }

    private static String require(Map<String, String> fields, String name) {
        String value = fields.get(name);
        if (value == null) {
            throw new IllegalArgumentException("Thiếu trường " + name);
        }
        return value;
    }
}
