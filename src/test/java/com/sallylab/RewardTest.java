package com.sallylab;

import com.sallylab.reward.RewardResult;
import com.sallylab.reward.RewardService;
import com.sallylab.reward.RewardStatus;
import com.sallylab.reward.RewardWinner;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.mongodb.core.query.Query;
import reactor.core.publisher.Flux;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.data.mongodb.core.query.Criteria.where;

/** #2 Suất quà giới hạn: nhiều người tranh MỘT con số trên Redis. */
class RewardTest extends IntegrationTestBase {

    @Autowired RewardService rewards;

    @Test
    void manyConcurrentClaims_neverGiveOutMoreThanTheQuota() {
        String survey = createOpenSurvey("Quà 5 suất", 5);
        List<String> users = submittedUsers(survey, 20);

        // 20 người bấm nhận quà cùng lúc.
        Map<RewardStatus, Long> results = Flux.fromIterable(users)
                .flatMap(user -> rewards.claim(survey, user), 20)
                .map(RewardResult::status)
                .collectList().block()
                .stream().collect(Collectors.groupingBy(Function.identity(), Collectors.counting()));

        assertThat(results.get(RewardStatus.WON)).isEqualTo(5);
        assertThat(results.get(RewardStatus.SOLD_OUT)).isEqualTo(15);
        assertThat(winnersInMongo(survey)).isEqualTo(5);
        assertThat(redis.opsForValue().get("reward:" + survey + ":left").block()).isEqualTo("0");
    }

    @Test
    void sameUserClickingManyTimes_getsOnlyOneSlot() {
        String survey = createOpenSurvey("Bấm nhiều lần", 3);
        String user = submittedUsers(survey, 1).get(0);

        List<RewardStatus> results = Flux.range(0, 10)
                .flatMap(i -> rewards.claim(survey, user), 10)
                .map(RewardResult::status)
                .collectList().block();

        assertThat(results).filteredOn(status -> status == RewardStatus.WON).hasSize(1);
        assertThat(results).filteredOn(status -> status == RewardStatus.ALREADY_WON).hasSize(9);
        assertThat(redis.opsForValue().get("reward:" + survey + ":left").block()).isEqualTo("2");
        assertThat(winnersInMongo(survey)).isEqualTo(1);
    }

    @Test
    void claimingBeforeSubmitting_isRejected() {
        String survey = createOpenSurvey("Chưa nộp", 3);
        String user = newUser();
        start(survey, user).expectStatus().isOk();

        web.post().uri("/surveys/{id}/reward", survey).header("X-User-Id", user).exchange()
                .expectStatus().isEqualTo(409);
    }

    @Test
    void whenRedisLosesTheQuota_itIsRebuiltFromTheWinnersInMongo() {
        String survey = createOpenSurvey("Redis mất số suất", 3);
        List<String> users = submittedUsers(survey, 4);
        assertThat(rewards.claim(survey, users.get(0)).block().status()).isEqualTo(RewardStatus.WON);
        assertThat(rewards.claim(survey, users.get(1)).block().status()).isEqualTo(RewardStatus.WON);

        // Giả lập Redis khởi động lại không còn dữ liệu.
        redis.delete("reward:" + survey + ":left", "reward:" + survey + ":winners").block();

        // Còn lại = 3 suất − 2 người đã trúng (trong MongoDB) = 1. Không phát lại từ đầu.
        assertThat(rewards.claim(survey, users.get(2)).block().status()).isEqualTo(RewardStatus.WON);
        assertThat(rewards.claim(survey, users.get(3)).block().status()).isEqualTo(RewardStatus.SOLD_OUT);
        assertThat(winnersInMongo(survey)).isEqualTo(3);

        // Người đã trúng xem lại kết quả (đọc MongoDB).
        web.get().uri("/surveys/{id}/reward", survey).header("X-User-Id", users.get(0)).exchange()
                .expectStatus().isOk()
                .expectBody().jsonPath("$.won").isEqualTo(true).jsonPath("$.remaining").isEqualTo(0);
    }

    private List<String> submittedUsers(String survey, int count) {
        List<String> users = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            String user = newUser();
            completeSurvey(survey, user);
            users.add(user);
        }
        return users;
    }

    private long winnersInMongo(String survey) {
        return mongo.count(new Query(where("surveyId").is(survey)), RewardWinner.class).block();
    }
}
