package com.sallylab;

import org.junit.jupiter.api.Test;
import org.springframework.test.web.reactive.server.EntityExchangeResult;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * #3 Rate limit: token bucket trên Redis cho mỗi người dùng (profile test: tối đa 15 token, nạp 5 token/giây). Nộp bài
 * không bị giới hạn.
 */
class RateLimitTest extends IntegrationTestBase {

    @Test
    void tooManyWritesFromOneUser_get429WithRetryAfter_andOtherUsersAreUnaffected() {
        String survey = createOpenSurvey("Spam");
        String spammer = newUser();
        start(survey, spammer).expectStatus().isOk();

        int rejected = 0;
        String retryAfter = null;
        for (int seq = 1; seq <= 40; seq++) {
            EntityExchangeResult<byte[]> result = answer(survey, spammer, "q3", "\"spam " + seq + "\"", seq)
                    .expectBody().returnResult();
            if (result.getStatus().value() == 429) {
                rejected++;
                retryAfter = result.getResponseHeaders().getFirst("Retry-After");
            }
        }

        // 40 request trong khoảng một giây: xô 15 token chỉ nạp thêm vài token, phần lớn số còn lại bị chặn.
        assertThat(rejected).isGreaterThanOrEqualTo(10);
        assertThat(retryAfter).isNotNull();

        // Người khác không bị ảnh hưởng: mỗi người một xô.
        String other = newUser();
        start(survey, other).expectStatus().isOk();
        answer(survey, other, "q1", "\"A\"", 1).expectStatus().isOk();
    }

    @Test
    void submit_isNeverRateLimited_evenWhenTheBucketIsEmpty() {
        String survey = createOpenSurvey("Nộp sát giờ");
        String user = newUser();
        start(survey, user).expectStatus().isOk();
        answer(survey, user, "q1", "\"A\"", 1).expectStatus().isOk();
        answer(survey, user, "q4", "5", 1).expectStatus().isOk();

        // Sát giờ: lưu liên tục tới khi hết token.
        int rejected = 0;
        for (int seq = 1; seq <= 40 && rejected == 0; seq++) {
            EntityExchangeResult<byte[]> result = answer(survey, user, "q3", "\"sửa " + seq + "\"", seq)
                    .expectBody().returnResult();
            if (result.getStatus().value() == 429) {
                rejected++;
            }
        }
        assertThat(rejected).as("đã hết token").isEqualTo(1);

        // Nộp bài vẫn đi qua: chặn lúc này là mất bài.
        submit(survey, user).expectStatus().isOk().expectBody().jsonPath("$.status").isEqualTo("SUBMITTED");
    }
}
