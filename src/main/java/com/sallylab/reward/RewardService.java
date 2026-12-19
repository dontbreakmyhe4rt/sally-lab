package com.sallylab.reward;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.sallylab.config.SallyProperties;
import com.sallylab.response.ResponseStatus;
import com.sallylab.response.SurveyResponse;
import com.sallylab.survey.Survey;
import com.sallylab.survey.SurveyCache;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.web.server.ResponseStatusException;
import reactor.core.publisher.Mono;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

import static org.springframework.data.mongodb.core.query.Criteria.where;

/**
 * "N người nộp bài và bấm nhận quà sớm nhất được một suất": bài toán flash sale, nhiều người tranh MỘT con số.
 *
 * <h2>Vì sao không làm trên MongoDB</h2>
 * {@code findAndModify({_id, remaining: {$gt: 0}}, {$inc: {remaining: -1}})} đúng, nhưng mọi request cùng sửa MỘT
 * document: chúng xếp hàng lần lượt trên document đó (hot key), độ trễ tăng theo số người chờ. Ở đây con số nằm trên
 * Redis, một script Lua làm trọn "đã nhận chưa? còn suất không? trừ suất, ghi tên" trong vài micro giây, nguyên khối.
 *
 * <h2>Ba lớp, rẻ nhất chặn trước</h2>
 * <ol>
 *   <li><b>Cờ hết suất trong JVM</b> (Caffeine, {@code sally.reward.sold-out-ttl}): hàng nghìn request bấm sau đó trả
 *       lời ngay, không gọi Redis, không gọi MongoDB. Sau khi hết suất, đây là phần lớn traffic.</li>
 *   <li><b>Script Lua trên Redis:</b> quyết định ai trúng. Không bao giờ phát quá số suất.</li>
 *   <li><b>MongoDB {@code reward_winners}</b> với {@code _id = surveyId:userId}: nguồn sự thật, khóa duy nhất chặn trùng.</li>
 * </ol>
 *
 * <h2>Redis và MongoDB lệch nhau (ghi kép)</h2>
 * <ul>
 *   <li>Redis trừ suất xong mà ghi MongoDB lỗi: trả suất lại ({@code RELEASE}) rồi báo lỗi; người dùng bấm lại.</li>
 *   <li>Instance chết giữa hai bước: mất một suất (Redis đã trừ, MongoDB không có). Phát THIẾU chứ không phát THỪA;
 *       đối soát định kỳ số người trúng trên MongoDB với số suất để bù (lab không làm).</li>
 *   <li>Redis mất dữ liệu: lần nhận sau thấy chưa khởi tạo, dựng lại từ MongoDB: còn lại = quota − số người đã trúng.</li>
 * </ul>
 */
@Service
public class RewardService {

    private static final Logger log = LoggerFactory.getLogger(RewardService.class);

    private static final long NOT_INITIALIZED = -1;
    private static final long SOLD_OUT = 0;
    private static final long WON = 1;

    /** KEYS: còn lại, người trúng. ARGV: userId. Trả về 2 đã trúng, 1 vừa trúng, 0 hết suất, -1 chưa khởi tạo. */
    private static final RedisScript<Long> CLAIM = RedisScript.of("""
            if redis.call('SISMEMBER', KEYS[2], ARGV[1]) == 1 then return 2 end
            local left = redis.call('GET', KEYS[1])
            if not left then return -1 end
            if tonumber(left) <= 0 then return 0 end
            redis.call('DECR', KEYS[1])
            redis.call('SADD', KEYS[2], ARGV[1])
            return 1
            """, Long.class);

    /** Trả lại suất khi ghi MongoDB không thành. Chỉ trả nếu người này đang giữ suất, để không trả hai lần. */
    private static final RedisScript<Long> RELEASE = RedisScript.of("""
            if redis.call('SREM', KEYS[2], ARGV[1]) == 1 then
              redis.call('INCR', KEYS[1])
              return 1
            end
            return 0
            """, Long.class);

    /**
     * Khởi tạo chỉ khi chưa có (nhiều instance cùng khởi tạo thì một instance thắng). ARGV: số còn lại, rồi danh sách
     * người đã trúng. Danh sách rất lớn thì phải chia nhiều lần SADD; lab giả định số suất nhỏ.
     */
    private static final RedisScript<Long> INIT = RedisScript.of("""
            if redis.call('EXISTS', KEYS[1]) == 1 then return 0 end
            redis.call('SET', KEYS[1], ARGV[1])
            for i = 2, #ARGV do redis.call('SADD', KEYS[2], ARGV[i]) end
            return 1
            """, Long.class);

    private final ReactiveStringRedisTemplate redis;
    private final ReactiveMongoTemplate mongo;
    private final SurveyCache surveys;
    /** Cờ "hết suất" theo surveyId. Chỉ đọc/ghi một giá trị có sẵn, không tải gì: Caffeine đồng bộ là đủ. */
    private final Cache<String, Boolean> soldOut;

    public RewardService(ReactiveStringRedisTemplate redis, ReactiveMongoTemplate mongo, SurveyCache surveys,
                         SallyProperties props) {
        this.redis = redis;
        this.mongo = mongo;
        this.surveys = surveys;
        // Hết hạn sau một lúc: suất được trả lại (ghi MongoDB lỗi) thì vẫn có người nhận được.
        this.soldOut = Caffeine.newBuilder()
                .expireAfterWrite(props.reward().soldOutTtl())
                .maximumSize(10_000)
                .build();
    }

    public Mono<RewardResult> claim(String surveyId, String userId) {
        if (soldOut.getIfPresent(surveyId) != null) {
            return Mono.just(new RewardResult(RewardStatus.SOLD_OUT));
        }
        return rewardSurvey(surveyId)
                .flatMap(survey -> requireSubmitted(surveyId, userId)
                        .then(runClaim(survey, userId))
                        .flatMap(code -> code == NOT_INITIALIZED
                                ? initialize(survey).then(runClaim(survey, userId))
                                : Mono.just(code))
                        .flatMap(code -> settle(survey, userId, code)));
    }

    public Mono<RewardView> view(String surveyId, String userId) {
        Mono<Long> remaining = redis.opsForValue().get(remainingKey(surveyId)).map(Long::parseLong).defaultIfEmpty(-1L);
        Mono<Boolean> won = mongo.exists(new Query(where("_id").is(RewardWinner.idOf(surveyId, userId))), RewardWinner.class);
        return rewardSurvey(surveyId).then(Mono.zip(remaining, won, RewardView::new));
    }

    /** Nạp sẵn số suất lên Redis khi mở khảo sát, để request đầu tiên không phải khởi tạo. */
    public Mono<Void> prepare(Survey survey) {
        return survey.hasReward() ? initialize(survey) : Mono.empty();
    }

    // ------------------------------------------------------------------ các bước

    private Mono<Long> runClaim(Survey survey, String userId) {
        return redis.execute(CLAIM, keys(survey.id()), List.of(userId)).next();
    }

    private Mono<RewardResult> settle(Survey survey, String userId, long code) {
        if (code == SOLD_OUT) {
            soldOut.put(survey.id(), Boolean.TRUE);
            return Mono.just(new RewardResult(RewardStatus.SOLD_OUT));
        }
        if (code == WON) {
            RewardWinner winner = new RewardWinner(RewardWinner.idOf(survey.id(), userId), survey.id(), userId, Instant.now());
            return mongo.insert(winner)
                    .thenReturn(new RewardResult(RewardStatus.WON))
                    // Đã có trong MongoDB (Redis được dựng lại và thiếu tên người này): trả suất vừa trừ.
                    .onErrorResume(DuplicateKeyException.class, e -> release(survey.id(), userId)
                            .thenReturn(new RewardResult(RewardStatus.ALREADY_WON)))
                    .onErrorResume(e -> !(e instanceof DuplicateKeyException), e -> {
                        log.warn("Ghi người trúng {} của khảo sát {} lỗi, trả lại suất: {}", userId, survey.id(), e.toString());
                        return release(survey.id(), userId).then(Mono.error(new ResponseStatusException(
                                HttpStatus.SERVICE_UNAVAILABLE, "Chưa ghi nhận được, vui lòng thử lại")));
                    });
        }
        if (code == NOT_INITIALIZED) {
            return Mono.error(new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "Chưa sẵn sàng, vui lòng thử lại"));
        }
        return Mono.just(new RewardResult(RewardStatus.ALREADY_WON));
    }

    private Mono<Void> release(String surveyId, String userId) {
        return redis.execute(RELEASE, keys(surveyId), List.of(userId)).then()
                .onErrorResume(e -> {
                    log.error("Không trả lại được suất của {} ở khảo sát {}: {}", userId, surveyId, e.toString());
                    return Mono.empty();
                });
    }

    /** Dựng số suất từ MongoDB: còn lại = quota − số người đã trúng. */
    private Mono<Void> initialize(Survey survey) {
        return mongo.find(new Query(where("surveyId").is(survey.id())), RewardWinner.class)
                .map(RewardWinner::userId)
                .collectList()
                .flatMap(winners -> {
                    List<String> args = new ArrayList<>();
                    args.add(String.valueOf(Math.max(0, survey.rewardQuota() - winners.size())));
                    args.addAll(winners);
                    return redis.execute(INIT, keys(survey.id()), args).then();
                });
    }

    /** Bấm nhận quà khi chưa nộp bài: từ chối. Đọc theo _id nên rải đều, không phải điểm nóng. */
    private Mono<Void> requireSubmitted(String surveyId, String userId) {
        Query submitted = new Query(where("_id").is(SurveyResponse.idOf(surveyId, userId))
                .and("status").is(ResponseStatus.SUBMITTED));
        return mongo.exists(submitted, SurveyResponse.class)
                .flatMap(ok -> ok ? Mono.<Void>empty() : Mono.error(new ResponseStatusException(HttpStatus.CONFLICT,
                        "Cần nộp bài trước khi nhận quà")));
    }

    private Mono<Survey> rewardSurvey(String surveyId) {
        return surveys.get(surveyId)
                .filter(Survey::hasReward)
                .switchIfEmpty(Mono.error(() -> new ResponseStatusException(HttpStatus.NOT_FOUND,
                        "Khảo sát " + surveyId + " không có quà")));
    }

    private static List<String> keys(String surveyId) {
        return List.of(remainingKey(surveyId), "reward:" + surveyId + ":winners");
    }

    static String remainingKey(String surveyId) {
        return "reward:" + surveyId + ":left";
    }
}
