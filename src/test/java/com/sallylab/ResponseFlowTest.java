package com.sallylab;

import com.sallylab.config.AutosaveProperties;
import com.sallylab.response.ResponseService;
import com.sallylab.response.ResponseStatus;
import com.sallylab.response.SurveyResponse;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.mongodb.core.query.Query;
import reactor.core.publisher.Flux;

import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.springframework.data.mongodb.core.query.Criteria.where;

/**
 * Luồng GHI NHIỀU: bắt đầu làm, lưu từng câu ngay khi chọn, nộp bài.
 *
 * <p>Chạy ở chế độ mặc định (autosave {@code buffered}: Redis Stream + bulkWrite). {@link DirectResponseFlowTest}
 * chạy lại đúng các test này ở chế độ {@code direct}: hai chế độ phải cho cùng KẾT QUẢ trong MongoDB. Khác biệt duy nhất
 * là phản hồi của request lưu câu: direct báo chính xác ngay (bỏ qua, 409), buffered chỉ báo "đã nhận" và bỏ request lạc
 * lúc ghi. Chỗ nào khác thì test ghi rõ bằng {@code autosave.buffered()}.
 */
class ResponseFlowTest extends IntegrationTestBase {

    @Autowired ResponseService responses;
    @Autowired MongoCommandLog commands;
    @Autowired AutosaveProperties autosave;

    @Test
    void autosave_outOfOrderRequests_keepTheLatestAnswer() {
        String survey = createOpenSurvey("Thứ tự request");
        String user = newUser();
        start(survey, user).expectStatus().isOk();

        // Người dùng chọn A (seq 1) rồi đổi sang B (seq 2), nhưng mạng đưa B tới trước.
        answer(survey, user, "q1", "\"B\"", 2).expectStatus().isOk().expectBody().jsonPath("$.saved").isEqualTo(true);
        // direct: báo bỏ qua ngay (saved=false, currentSeq=2). buffered: "đã nhận", bị bỏ lúc consumer ghi.
        answer(survey, user, "q1", "\"A\"", 1).expectStatus().isOk()
                .expectBody().jsonPath("$.saved").isEqualTo(autosave.buffered());
        awaitWritten();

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
        awaitWritten();   // buffered: đọc bài làm là đọc MongoDB, consumer chậm vài chục mili giây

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
    void autosave_beforeStarting_writesNothing() {
        String survey = createOpenSurvey("Chưa bắt đầu");
        String user = newUser();
        // direct: 409. buffered: không đọc MongoDB khi nhận nên chỉ báo "đã nhận"; consumer không tạo bài làm (không upsert).
        answer(survey, user, "q1", "\"A\"", 1).expectStatus().isEqualTo(autosave.buffered() ? 200 : 409);
        awaitWritten();

        assertThat(stored(survey, user)).isNull();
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
    void submit_twice_isIdempotent_andLocksTheAnswers() {
        String survey = createOpenSurvey("Nộp hai lần");
        String user = newUser();
        start(survey, user).expectStatus().isOk();
        answer(survey, user, "q1", "\"C\"", 1).expectStatus().isOk();
        answer(survey, user, "q4", "4", 1).expectStatus().isOk();

        submit(survey, user).expectStatus().isOk().expectBody().jsonPath("$.status").isEqualTo("SUBMITTED");
        SurveyResponse first = mongo.findById(SurveyResponse.idOf(survey, user), SurveyResponse.class).block();
        submit(survey, user).expectStatus().isOk().expectBody().jsonPath("$.status").isEqualTo("SUBMITTED");
        SurveyResponse second = mongo.findById(SurveyResponse.idOf(survey, user), SurveyResponse.class).block();

        // Nộp lần 2 trả kết quả cũ, không ghi lại: thời điểm nộp không đổi.
        assertThat(second.submittedAt()).isEqualTo(first.submittedAt());

        // Đã nộp thì không sửa được (direct: 409; buffered: "đã nhận" nhưng consumer bỏ vì bài không còn IN_PROGRESS).
        answer(survey, user, "q1", "\"A\"", 2).expectStatus().isEqualTo(autosave.buffered() ? 200 : 409);
        awaitWritten();
        SurveyResponse after = stored(survey, user);
        assertThat(after.answersOrEmpty().get("q1").value()).isEqualTo("C");
        assertThat(after.answersOrEmpty().get("q4").value()).isEqualTo(4);
    }

    @Test
    void submit_withAFullCopyThatMatchesTheServer_costsExactlyOneWrite() {
        String survey = createOpenSurvey("Một lệnh ghi");
        String user = newUser();
        start(survey, user).expectStatus().isOk();
        answer(survey, user, "q1", "\"A\"", 1).expectStatus().isOk();
        answer(survey, user, "q3", "\"góp ý\"", 1).expectStatus().isOk();
        answer(survey, user, "q4", "5", 1).expectStatus().isOk();
        // buffered: chờ consumer ghi xong (những lệnh đó là của autosave, không tính vào lần nộp).
        awaitWritten();
        assertThat(stored(survey, user).answersOrEmpty()).containsOnlyKeys("q1", "q3", "q4");
        long before = commands.writesMentioning(SurveyResponse.idOf(survey, user));

        // Client gửi CẢ danh sách câu trả lời, trùng với server: so trong bộ nhớ, không câu nào phải ghi thêm.
        submitWithCopy(survey, user, """
                {"q1": {"value": "A", "seq": 1}, "q3": {"value": "góp ý", "seq": 1}, "q4": {"value": 5, "seq": 1}}""")
                .expectStatus().isOk().expectBody().jsonPath("$.status").isEqualTo("SUBMITTED");

        // Một findAndModify duy nhất đổi trạng thái (thay vì một lệnh cho mỗi câu trong bản sao).
        assertThat(commands.writesMentioning(SurveyResponse.idOf(survey, user)) - before).isEqualTo(1);
    }

    @Test
    void manyConcurrentStarts_forTheSameUser_createOneDocument() {
        String survey = createOpenSurvey("Bấm bắt đầu nhiều lần");
        String user = newUser();

        // 20 request "bắt đầu" cùng lúc (nhiều tab, bấm liên tục): _id = surveyId:userId nên chỉ ra một document.
        Flux.range(0, 20).flatMap(i -> responses.start(survey, user), 20).blockLast();

        long documents = mongo.count(new Query(where("surveyId").is(survey).and("userId").is(user)),
                SurveyResponse.class).block();
        assertThat(documents).isEqualTo(1);
    }

    // ------------------------------------------------------------------ bài thi có giới hạn thời gian

    @Test
    void start_setsADeadline_thatRestartingDoesNotReset() {
        String survey = createOpenSurvey("Đồng hồ", 600, null);
        String user = newUser();
        Instant before = Instant.now().truncatedTo(ChronoUnit.MILLIS);

        start(survey, user).expectStatus().isOk().expectBody().jsonPath("$.deadline").exists();
        Instant deadline = stored(survey, user).deadline();
        assertThat(deadline).isBetween(before.plusSeconds(600), Instant.now().plusSeconds(600));

        // Bấm "bắt đầu" lại (tab khác, tải lại trang): đồng hồ không chạy lại từ đầu.
        start(survey, user).expectStatus().isOk();
        assertThat(stored(survey, user).deadline()).isEqualTo(deadline);
    }

    @Test
    void deadline_isCappedByTheEndOfTheExamWindow() {
        Instant closesAt = Instant.now().plusSeconds(60).truncatedTo(ChronoUnit.SECONDS);
        String survey = createOpenSurvey("Vào muộn", 3600, closesAt);
        String user = newUser();

        // Làm bài 1 giờ nhưng đợt thi đóng sau 1 phút: hạn nộp là lúc đóng.
        start(survey, user).expectStatus().isOk();
        assertThat(stored(survey, user).deadline()).isEqualTo(closesAt);
    }

    @Test
    void start_afterTheExamWindowCloses_isRejected() {
        String survey = createOpenSurvey("Đợt thi kết thúc", 3600, Instant.now().plusSeconds(1));

        // Không ai đóng khảo sát: hết giờ là tự đóng, theo đồng hồ.
        await().atMost(Duration.ofSeconds(5))
                .untilAsserted(() -> start(survey, newUser()).expectStatus().isEqualTo(409));
    }

    @Test
    void autosave_isAcceptedWithinTheGrace_andRejectedAfterIt() {
        String survey = createOpenSurvey("Hết giờ");
        String user = newUser();
        start(survey, user).expectStatus().isOk();

        // Hết giờ 1 giây trước, vẫn trong grace (5 giây ở profile test): request gửi trước giờ, đến muộn vì mạng.
        setDeadline(survey, user, Instant.now().minusSeconds(1));
        answer(survey, user, "q1", "\"A\"", 1).expectStatus().isOk();

        // Quá hạn nộp + grace (hoặc job tự nộp đã nộp bài): không được ghi. direct: 409; buffered: consumer bỏ.
        setDeadline(survey, user, Instant.now().minusSeconds(60));
        answer(survey, user, "q1", "\"B\"", 2).expectStatus().isEqualTo(autosave.buffered() ? 200 : 409);
        awaitWritten();

        assertThat(stored(survey, user).answersOrEmpty().get("q1").value()).isEqualTo("A");
    }

    @Test
    void submit_withinTheGrace_stillWritesTheClientsCopy() {
        String survey = createOpenSurvey("Nộp sát giờ");
        String user = newUser();
        start(survey, user).expectStatus().isOk();
        answer(survey, user, "q1", "\"A\"", 1).expectStatus().isOk();

        setDeadline(survey, user, Instant.now().minusSeconds(1));
        submitWithCopy(survey, user, "{\"q4\": {\"value\": 5, \"seq\": 1}}").expectStatus().isOk();

        assertThat(stored(survey, user).answersOrEmpty()).containsKeys("q1", "q4");
    }

    @Test
    void submit_afterTheGrace_needsNoRequiredAnswers_andIgnoresTheLateCopy() {
        String survey = createOpenSurvey("Nộp khi đã hết giờ");
        String user = newUser();
        start(survey, user).expectStatus().isOk();
        answer(survey, user, "q1", "\"A\"", 1).expectStatus().isOk();

        setDeadline(survey, user, Instant.now().minusSeconds(60));
        // q4 (bắt buộc) chỉ có trong bản sao, gửi sau hạn nộp + grace: không được ghi. Hết giờ thì nộp những gì đang có,
        // không đòi đủ câu bắt buộc. (Job tự nộp có thể nộp trước: kết quả như nhau.)
        submitWithCopy(survey, user, "{\"q4\": {\"value\": 5, \"seq\": 1}}")
                .expectStatus().isOk().expectBody().jsonPath("$.status").isEqualTo("SUBMITTED");

        assertThat(stored(survey, user).answersOrEmpty()).containsKey("q1").doesNotContainKey("q4");
    }

    @Test
    void abandonedResponse_isSubmittedAutomatically_withTheAnswersSavedInTime() {
        String survey = createOpenSurvey("Bỏ dở");
        String user = newUser();
        start(survey, user).expectStatus().isOk();
        answer(survey, user, "q1", "\"B\"", 1).expectStatus().isOk();

        // Người làm đóng tab, không ai bấm nộp.
        setDeadline(survey, user, Instant.now().minusSeconds(60));

        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            SurveyResponse saved = stored(survey, user);
            assertThat(saved.status()).isEqualTo(ResponseStatus.SUBMITTED);
            assertThat(saved.answersOrEmpty().get("q1").value()).isEqualTo("B");
        });
    }
}
