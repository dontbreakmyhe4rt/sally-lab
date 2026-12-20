package com.sallylab.response;

import com.sallylab.config.ExamProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.domain.Sort;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

import java.time.Instant;

import static org.springframework.data.mongodb.core.query.Criteria.where;

/**
 * Nộp hộ bài của người bỏ dở (đóng tab, mất mạng, client không kịp tự nộp lúc hết giờ).
 *
 * <p>Mỗi lượt tìm tối đa {@code auto-submit-batch-size} bài {@code IN_PROGRESS} có {@code deadline < bây giờ − grace}
 * (index {@code status_deadline}, bài quá hạn lâu nhất trước), rồi nộp từng bài: đổi trạng thái với những câu MongoDB
 * đang có. Chờ hết grace mới nộp hộ: trong grace client vẫn có thể tự nộp kèm bản sao. Chế độ buffered: bài nào mà hàng
 * đợi còn câu nhận trước hạn nộp + grace chưa ghi thì để lượt sau (xem {@link ResponseService#autoSubmit}).
 *
 * <p>Mọi instance đều chạy job này. Không cần khóa phân tán: việc đổi trạng thái là update có điều kiện
 * {@code IN_PROGRESS}, nên hai instance nộp cùng một bài thì chỉ một bên ghi, bên kia nhận lại bài đã nộp. Cái giá là
 * làm thừa việc; tải lớn thì chia việc theo instance (ví dụ hash của {@code _id}) hoặc chỉ cho một instance chạy.
 */
@Component
public class AutoSubmitter {

    private static final Logger log = LoggerFactory.getLogger(AutoSubmitter.class);

    /** Nộp song song tối đa chừng này bài, để đợt nộp dồn lúc hết giờ không chiếm hết pool kết nối MongoDB. */
    private static final int CONCURRENCY = 8;

    private final ReactiveMongoTemplate mongo;
    private final ResponseService responses;
    private final ExamProperties props;

    public AutoSubmitter(ReactiveMongoTemplate mongo, ResponseService responses, ExamProperties props) {
        this.mongo = mongo;
        this.responses = responses;
        this.props = props;
    }

    @Scheduled(fixedDelayString = "${sally.exam.auto-submit-interval-ms}",
               initialDelayString = "${sally.exam.auto-submit-interval-ms}")
    public Mono<Void> submitExpired() {
        Query expired = new Query(where("status").is(ResponseStatus.IN_PROGRESS)
                .and("deadline").lt(Instant.now().minus(props.grace())))
                .with(Sort.by("deadline"))
                .limit(props.autoSubmitBatchSize());
        return mongo.find(expired, SurveyResponse.class)
                .flatMap(response -> responses.autoSubmit(response)
                        // Một bài lỗi không chặn các bài khác; lượt sau thử lại.
                        .onErrorResume(e -> {
                            log.warn("Không tự nộp được bài {}: {}", response.id(), e.toString());
                            return Mono.empty();
                        }), CONCURRENCY)
                .count()
                .doOnNext(count -> {
                    if (count > 0) {
                        log.info("Đã tự nộp {} bài quá hạn", count);
                    }
                })
                .onErrorResume(e -> {
                    log.warn("Lượt tự nộp lỗi, thử lại lượt sau: {}", e.toString());
                    return Mono.empty();
                })
                .then();
    }
}
