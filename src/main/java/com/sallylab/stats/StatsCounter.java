package com.sallylab.stats;

import com.sallylab.response.SurveyResponse;
import com.sallylab.survey.Question;
import com.sallylab.survey.Survey;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.ReactiveHashOperations;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

/**
 * Bộ đếm: lượt xem, người xem duy nhất, lượt bắt đầu, số lần lưu câu trả lời, lượt nộp, phân bố lựa chọn.
 *
 * <h2>Vì sao đếm trên Redis, không {@code $inc} thẳng vào MongoDB</h2>
 * Câu trả lời thì mỗi người ghi document của mình (ghi phân tán). Bộ đếm thì NGƯỢC LẠI: hàng chục nghìn người cùng tăng
 * MỘT con số, tức cùng sửa MỘT document. Mọi lần ghi xếp hàng trên một document đó (hot key), và ngốn I/O ghi của DB.
 * Redis tăng số trong RAM, một lệnh {@code HINCRBY} mất vài micro giây, chịu được hàng chục nghìn lần mỗi giây.
 * {@link StatsFlusher} định kỳ chép TỔNG sang MongoDB để báo cáo và để còn số liệu nếu Redis mất dữ liệu.
 *
 * <h2>Dữ liệu trên Redis</h2>
 * <pre>
 *  stats:{surveyId}   HASH  views, started, answerSaves, submitted, opt:{qid}:{chỉ số lựa chọn hoặc điểm}
 *  uv:{surveyId}      HyperLogLog các userId đã xem: đếm người duy nhất với ~12KB/khảo sát, sai số ~0,81%
 *  stats:dirty        SET   các khảo sát có số liệu mới, chờ StatsFlusher chép sang MongoDB
 * </pre>
 *
 * <h2>Đếm là việc PHỤ</h2>
 * Mọi lỗi ở đây (Redis chậm, Redis sập) chỉ được log, không làm hỏng request của người dùng: mất vài lượt đếm
 * chấp nhận được, mất câu trả lời thì không. Mỗi thao tác có timeout ngắn để Redis chậm không kéo chậm cả request.
 * started và submitted còn tính lại được từ dữ liệu gốc: xem {@link StatsService#rebuild}.
 */
@Component
public class StatsCounter {

    private static final Logger log = LoggerFactory.getLogger(StatsCounter.class);
    private static final Duration TIMEOUT = Duration.ofMillis(300);

    private final ReactiveStringRedisTemplate redis;
    private final ReactiveHashOperations<String, String, String> hash;

    public StatsCounter(ReactiveStringRedisTemplate redis) {
        this.redis = redis;
        this.hash = redis.opsForHash();
    }

    /** Một lượt mở form. userId có thể null (khách chưa đăng nhập): khi đó chỉ đếm lượt xem. */
    public Mono<Void> viewed(String surveyId, String userId) {
        Mono<Long> uniqueViewer = userId == null || userId.isBlank()
                ? Mono.empty()
                : redis.opsForHyperLogLog().add(StatsKeys.uniqueViewers(surveyId), userId);
        return bestEffort(surveyId, Mono.when(increment(surveyId, StatsKeys.VIEWS), uniqueViewer));
    }

    public Mono<Void> started(String surveyId) {
        return bestEffort(surveyId, increment(surveyId, StatsKeys.STARTED));
    }

    public Mono<Void> answerSaved(String surveyId) {
        return bestEffort(surveyId, increment(surveyId, StatsKeys.ANSWER_SAVES));
    }

    /**
     * Phân bố lựa chọn chỉ được đếm khi NỘP, từ câu trả lời cuối cùng. Đếm lúc autosave thì mỗi lần người dùng đổi ý
     * phải trừ lựa chọn cũ, cộng lựa chọn mới, rất dễ sai khi request đến sai thứ tự.
     */
    public Mono<Void> submitted(Survey survey, SurveyResponse response) {
        List<Mono<Long>> increments = new ArrayList<>();
        increments.add(increment(survey.id(), StatsKeys.SUBMITTED));
        for (Question question : survey.questions()) {
            SurveyResponse.Answer answer = response.answersOrEmpty().get(question.id());
            if (answer == null) {
                continue;
            }
            for (String choice : StatsKeys.countableKeys(question, answer.value())) {
                increments.add(increment(survey.id(), StatsKeys.option(question.id(), choice)));
            }
        }
        return bestEffort(survey.id(), Flux.merge(increments).then());
    }

    private Mono<Long> increment(String surveyId, String field) {
        return hash.increment(StatsKeys.counters(surveyId), field, 1L);
    }

    /** Đánh dấu khảo sát có số liệu mới, rồi nuốt mọi lỗi. */
    private Mono<Void> bestEffort(String surveyId, Mono<Void> work) {
        return work
                .then(redis.opsForSet().add(StatsKeys.DIRTY, surveyId))
                .timeout(TIMEOUT)
                .then()
                .onErrorResume(e -> {
                    log.warn("Không cập nhật được bộ đếm của khảo sát {}: {}", surveyId, e.toString());
                    return Mono.empty();
                });
    }
}
