package com.sallylab;

import org.junit.jupiter.api.Test;
import org.springframework.test.web.reactive.server.EntityExchangeResult;

import static org.assertj.core.api.Assertions.assertThat;

/** #3 Rate limit: token bucket trên Redis cho mỗi người dùng (profile test: tối đa 15 token, nạp 5 token/giây). */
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
}
