package com.sallylab;

import com.sallylab.stats.SurveyStats;
import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/** Bộ đếm trên Redis, chép định kỳ sang MongoDB, và tính lại được từ dữ liệu gốc. */
class StatsTest extends IntegrationTestBase {

    @Test
    void views_andUniqueViewers_areCountedInRedis_andFlushedToMongo() {
        String survey = createOpenSurvey("Lượt xem");
        String alice = newUser();
        String bob = newUser();
        for (String user : new String[] {alice, alice, bob}) {
            web.get().uri("/surveys/{id}", survey).header("X-User-Id", user).exchange().expectStatus().isOk();
        }
        web.get().uri("/surveys/{id}", survey).exchange().expectStatus().isOk();   // khách không có X-User-Id

        // 4 lượt xem, 2 người xem duy nhất (HyperLogLog: chính xác với số nhỏ như thế này).
        var live = stats(survey);
        assertThat(live.get("views").asLong()).isEqualTo(4);
        assertThat(live.get("uniqueViewers").asLong()).isEqualTo(2);

        // StatsFlusher (200ms/lượt trong profile test) chép tổng sang MongoDB.
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            SurveyStats saved = mongo.findById(survey, SurveyStats.class).block();
            assertThat(saved).isNotNull();
            assertThat(saved.views()).isEqualTo(4);
            assertThat(saved.uniqueViewers()).isEqualTo(2);
        });
    }

    @Test
    void whenRedisLosesTheCounters_theMongoSnapshotStillAnswers() {
        String survey = createOpenSurvey("Redis mất dữ liệu");
        for (int i = 0; i < 3; i++) {
            web.get().uri("/surveys/{id}", survey).exchange().expectStatus().isOk();
        }
        await().atMost(Duration.ofSeconds(10)).until(() -> {
            SurveyStats saved = mongo.findById(survey, SurveyStats.class).block();
            return saved != null && saved.views() == 3;
        });

        // Giả lập Redis khởi động lại không còn dữ liệu.
        redis.delete("stats:" + survey).block();

        // Đọc lấy số lớn hơn giữa Redis (0) và MongoDB (3).
        assertThat(stats(survey).get("views").asLong()).isEqualTo(3);
    }

    @Test
    void rebuild_recomputesStartedAndSubmitted_fromTheResponses() {
        String survey = createOpenSurvey("Tính lại");
        for (int i = 0; i < 3; i++) {
            start(survey, newUser()).expectStatus().isOk();
        }
        // Chờ số liệu đã được chép sang MongoDB, để StatsFlusher không chạy chen vào giữa bước làm lệch và bước tính lại.
        await().atMost(Duration.ofSeconds(10)).until(() -> {
            SurveyStats saved = mongo.findById(survey, SurveyStats.class).block();
            return saved != null && saved.started() == 3
                    && !Boolean.TRUE.equals(redis.opsForSet().isMember("stats:dirty", survey).block());
        });
        // Làm lệch bộ đếm trên Redis (không đánh dấu dirty nên StatsFlusher không chép số sai này đi).
        // Thực tế: pod chết sau khi ghi bài làm nhưng trước khi đếm, hoặc đếm trùng.
        redis.opsForHash().put("stats:" + survey, "started", "99").block();
        assertThat(stats(survey).get("started").asLong()).isEqualTo(99);

        web.post().uri("/admin/surveys/{id}/stats/rebuild", survey).exchange()
                .expectStatus().isOk()
                .expectBody().jsonPath("$.started").isEqualTo(3).jsonPath("$.submitted").isEqualTo(0);
    }
}
