package com.sallylab;

import com.sallylab.response.ResponseService;
import com.sallylab.response.SurveyResponse;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.mongodb.core.query.Query;
import reactor.core.publisher.Flux;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.springframework.data.mongodb.core.query.Criteria.where;

/**
 * Luồng GHI NHIỀU: bắt đầu làm, lưu từng câu ngay khi chọn, nộp bài.
 *
 * <p>Chạy ở chế độ mặc định (autosave {@code buffered}: Redis + stream + bulkWrite). {@link DirectResponseFlowTest}
 * chạy lại đúng các test này ở chế độ {@code direct}: hai chế độ phải cho cùng một hành vi nhìn từ phía người dùng.
 */
class ResponseFlowTest extends IntegrationTestBase {

    @Autowired ResponseService responses;

    @Test
    void autosave_outOfOrderRequests_keepTheLatestAnswer() {
        String survey = createOpenSurvey("Thứ tự request");
        String user = newUser();
        start(survey, user).expectStatus().isOk();

        // Người dùng chọn A (seq 1) rồi đổi sang B (seq 2), nhưng mạng đưa B tới trước.
        answer(survey, user, "q1", "\"B\"", 2).expectStatus().isOk().expectBody().jsonPath("$.saved").isEqualTo(true);
        answer(survey, user, "q1", "\"A\"", 1).expectStatus().isOk()
                .expectBody().jsonPath("$.saved").isEqualTo(false).jsonPath("$.currentSeq").isEqualTo(2);

        // Request cũ đến muộn không đè được câu trả lời mới.
        web.get().uri("/surveys/{id}/responses", survey).header("X-User-Id", user).exchange()
                .expectStatus().isOk()
                .expectBody().jsonPath("$.answers.q1.value").isEqualTo("B");
    }

    @Test
    void autosave_eachQuestionIsAnIndependentField() {
        String survey = createOpenSurvey("Nhiều câu");
        String user = newUser();
        start(survey, user).expectStatus().isOk();

        answer(survey, user, "q1", "\"A\"", 1).expectStatus().isOk();
        answer(survey, user, "q2", "[\"x\", \"z\", \"x\"]", 1).expectStatus().isOk();
        answer(survey, user, "q4", "5", 1).expectStatus().isOk();

        web.get().uri("/surveys/{id}/responses", survey).header("X-User-Id", user).exchange()
                .expectBody()
                .jsonPath("$.answers.q1.value").isEqualTo("A")
                .jsonPath("$.answers.q2.value.length()").isEqualTo(2)   // trùng lặp bị loại
                .jsonPath("$.answers.q4.value").isEqualTo(5);
    }

    @Test
    void autosave_invalidValues_areRejected() {
        String survey = createOpenSurvey("Dữ liệu sai");
        String user = newUser();
        start(survey, user).expectStatus().isOk();

        answer(survey, user, "q1", "\"D\"", 1).expectStatus().isBadRequest();      // không có lựa chọn D
        answer(survey, user, "q4", "9", 1).expectStatus().isBadRequest();          // điểm ngoài 1..5
        answer(survey, user, "q9", "\"A\"", 1).expectStatus().isNotFound();        // không có câu q9
        answer(survey, user, "q1", "\"A\"", 0).expectStatus().isBadRequest();      // seq phải từ 1
    }

    @Test
    void autosave_beforeStarting_isRejected() {
        String survey = createOpenSurvey("Chưa bắt đầu");
        answer(survey, newUser(), "q1", "\"A\"", 1).expectStatus().isEqualTo(409);
    }

    @Test
    void submit_withMissingRequiredAnswer_isRejected() {
        String survey = createOpenSurvey("Thiếu câu bắt buộc");
        String user = newUser();
        start(survey, user).expectStatus().isOk();
        answer(survey, user, "q1", "\"A\"", 1).expectStatus().isOk();   // thiếu q4 (bắt buộc)

        submit(survey, user).expectStatus().isBadRequest();
    }

    @Test
    void submit_withTheClientsCopy_fillsInAnswersTheServerNeverReceived() {
        String survey = createOpenSurvey("Bản sao của client");
        String user = newUser();
        start(survey, user).expectStatus().isOk();
        answer(survey, user, "q1", "\"A\"", 1).expectStatus().isOk();
        // q4 chưa từng tới server (bị 429 hoặc mất cùng Redis), nhưng client vẫn giữ trên màn hình.

        submitWithCopy(survey, user, """
                {"q1": {"value": "A", "seq": 1}, "q4": {"value": 5, "seq": 1}}""")
                .expectStatus().isOk()
                .expectBody()
                .jsonPath("$.status").isEqualTo("SUBMITTED")
                .jsonPath("$.answers.q1.value").isEqualTo("A")
                .jsonPath("$.answers.q4.value").isEqualTo(5);
    }

    @Test
    void submit_anOlderClientCopy_doesNotOverwriteANewerAnswer() {
        String survey = createOpenSurvey("Bản sao cũ hơn");
        String user = newUser();
        start(survey, user).expectStatus().isOk();
        answer(survey, user, "q1", "\"A\"", 1).expectStatus().isOk();
        answer(survey, user, "q1", "\"C\"", 2).expectStatus().isOk();
        answer(survey, user, "q4", "4", 1).expectStatus().isOk();

        // Tab cũ còn giữ q1 = "A" (seq 1): điều kiện seq giữ lại "C" (seq 2).
        submitWithCopy(survey, user, """
                {"q1": {"value": "A", "seq": 1}}""")
                .expectStatus().isOk()
                .expectBody()
                .jsonPath("$.answers.q1.value").isEqualTo("C")
                .jsonPath("$.answers.q1.seq").isEqualTo(2);
    }

    @Test
    void submit_withAnInvalidCopy_isRejected_andTheResponseStaysEditable() {
        String survey = createOpenSurvey("Bản sao sai");
        String user = newUser();
        start(survey, user).expectStatus().isOk();
        answer(survey, user, "q1", "\"A\"", 1).expectStatus().isOk();

        submitWithCopy(survey, user, """
                {"q9": {"value": "A", "seq": 1}}""").expectStatus().isBadRequest();      // câu hỏi lạ
        submitWithCopy(survey, user, """
                {"q1": {"value": "Z", "seq": 2}}""").expectStatus().isBadRequest();      // không có lựa chọn Z
        submitWithCopy(survey, user, """
                {"q4": {"value": 3, "seq": 0}}""").expectStatus().isBadRequest();        // seq phải >= 1

        // Bị từ chối trước khi khóa: vẫn lưu tiếp được.
        answer(survey, user, "q1", "\"B\"", 2).expectStatus().isOk()
                .expectBody().jsonPath("$.saved").isEqualTo(true);
    }

    @Test
    void submit_twice_isIdempotent_andCountedOnce_andLocksTheAnswers() {
        String survey = createOpenSurvey("Nộp hai lần");
        String user = newUser();
        start(survey, user).expectStatus().isOk();
        answer(survey, user, "q1", "\"C\"", 1).expectStatus().isOk();
        answer(survey, user, "q4", "4", 1).expectStatus().isOk();

        submit(survey, user).expectStatus().isOk().expectBody().jsonPath("$.status").isEqualTo("SUBMITTED");
        submit(survey, user).expectStatus().isOk().expectBody().jsonPath("$.status").isEqualTo("SUBMITTED");

        // Đã nộp thì không sửa được.
        answer(survey, user, "q1", "\"A\"", 2).expectStatus().isEqualTo(409);
        // Chỉ đếm một lần nộp; phân bố lấy từ câu trả lời cuối: q1 = "C" (chỉ số 2), q4 = 4 điểm.
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            var current = stats(survey);
            assertThat(current.get("submitted").asLong()).isEqualTo(1);
            assertThat(current.get("options").get("q1:2").asLong()).isEqualTo(1);
            assertThat(current.get("options").get("q4:4").asLong()).isEqualTo(1);
        });
    }

    @Test
    void manyConcurrentStarts_forTheSameUser_createOneDocument_andCountOnce() {
        String survey = createOpenSurvey("Bấm bắt đầu nhiều lần");
        String user = newUser();

        // 20 request "bắt đầu" cùng lúc (nhiều tab, bấm liên tục): _id = surveyId:userId nên chỉ ra một document.
        Flux.range(0, 20).flatMap(i -> responses.start(survey, user), 20).blockLast();

        long documents = mongo.count(new Query(where("surveyId").is(survey).and("userId").is(user)),
                SurveyResponse.class).block();
        assertThat(documents).isEqualTo(1);
        assertThat(stats(survey).get("started").asLong()).isEqualTo(1);
    }
}
