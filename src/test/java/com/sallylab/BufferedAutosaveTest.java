package com.sallylab;

import com.sallylab.response.ResponseStatus;
import com.sallylab.response.SurveyResponse;
import org.junit.jupiter.api.Test;
import org.springframework.data.domain.Range;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.data.redis.connection.stream.Consumer;
import org.springframework.data.redis.core.script.RedisScript;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.springframework.data.mongodb.core.query.Criteria.where;

/**
 * #1 Gom ghi: câu trả lời đi qua Redis Stream, consumer ghi MongoDB theo lô. Chế độ mặc định là buffered. Không có bản
 * nháp: trên Redis chỉ có stream.
 */
class BufferedAutosaveTest extends IntegrationTestBase {

    private static final String STREAM = "answers:stream";
    private static final String GROUP = "answer-writers";

    /**
     * Giả lập một consumer nhận bản ghi rồi chết trước khi ghi MongoDB: XADD rồi XREADGROUP bằng tên "dead-consumer"
     * trong cùng một script, để consumer thật của ứng dụng không kịp lấy bản ghi trước.
     */
    private static final RedisScript<Long> ADD_AND_ABANDON = RedisScript.of("""
            redis.call('XADD', KEYS[1], '*', 'rid', ARGV[1], 'qid', ARGV[2], 'seq', ARGV[3], 'v', ARGV[4], 't', ARGV[5])
            redis.call('XREADGROUP', 'GROUP', ARGV[6], 'dead-consumer', 'COUNT', 100, 'STREAMS', KEYS[1], '>')
            return 1
            """, Long.class);

    @Test
    void answers_reachMongo_inTheBackground_andTheStreamIsDrained() {
        String survey = createOpenSurvey("Gom ghi");
        String user = newUser();
        start(survey, user).expectStatus().isOk();

        answer(survey, user, "q1", "\"A\"", 1).expectStatus().isOk();
        answer(survey, user, "q1", "\"C\"", 2).expectStatus().isOk();   // đổi ý: cùng lô thì chỉ còn một lệnh ghi
        answer(survey, user, "q4", "5", 1).expectStatus().isOk();

        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            SurveyResponse saved = mongo.findById(SurveyResponse.idOf(survey, user), SurveyResponse.class).block();
            assertThat(saved.answersOrEmpty()).containsKeys("q1", "q4");
            assertThat(saved.answersOrEmpty().get("q1").value()).isEqualTo("C");
            assertThat(saved.answersOrEmpty().get("q1").seq()).isEqualTo(2);
            assertThat(saved.answersOrEmpty().get("q4").value()).isEqualTo(5);
        });
    }

    @Test
    void recordAbandonedByADeadConsumer_isReclaimed_andWritten() {
        String survey = createOpenSurvey("Consumer chết");
        String user = newUser();
        start(survey, user).expectStatus().isOk();
        String responseId = SurveyResponse.idOf(survey, user);

        redis.execute(ADD_AND_ABANDON, List.of(STREAM), List.of(responseId, "q3", "1", "\"từ consumer đã chết\"",
                String.valueOf(System.currentTimeMillis()), GROUP)).blockLast();

        // Sau reclaim-min-idle (500ms trong profile test), consumer còn sống nhận lại và ghi.
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            SurveyResponse saved = mongo.findById(responseId, SurveyResponse.class).block();
            assertThat(saved.answersOrEmpty()).containsKey("q3");
            assertThat(saved.answersOrEmpty().get("q3").value()).isEqualTo("từ consumer đã chết");
            assertThat(redis.opsForStream().pending(STREAM, Consumer.from(GROUP, "dead-consumer")).block().size())
                    .isZero();
        });
    }

    @Test
    void malformedRecord_goesToTheDeadLetterStream_withoutBlockingOthers() {
        String marker = UUID.randomUUID().toString();
        redis.opsForStream().add(STREAM, Map.of("marker", marker)).block();   // thiếu rid, qid, seq...

        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            var dead = redis.<String, String>opsForStream().range("answers:dead", Range.unbounded()).collectList().block();
            assertThat(dead).anyMatch(record -> marker.equals(record.getValue().get("marker")));
        });
    }

    /**
     * Khe hở của ghi đệm: câu đã báo "đã nhận" nhưng mới nằm trong stream, Redis mất dữ liệu trước khi consumer ghi
     * xuống MongoDB. Giả lập: xóa câu q4 khỏi MongoDB sau khi stream đã rỗng. Nộp không kèm bản sao thì thiếu câu bắt
     * buộc; nộp kèm bản sao của client thì câu được bổ sung.
     */
    @Test
    void answersLostWithRedis_areRecoveredFromTheClientsCopy_onSubmit() {
        String survey = createOpenSurvey("Redis mất câu trả lời");
        String user = newUser();
        start(survey, user).expectStatus().isOk();
        answer(survey, user, "q1", "\"B\"", 1).expectStatus().isOk();
        answer(survey, user, "q4", "5", 1).expectStatus().isOk();   // 200: client tin là đã lưu
        String responseId = SurveyResponse.idOf(survey, user);
        // Chờ consumer ghi xong VÀ xóa bản ghi khỏi stream, để không có lần ghi nào đến sau bước giả lập bên dưới.
        awaitWritten();

        // Redis mất dữ liệu trước khi q4 kịp xuống MongoDB.
        mongo.updateFirst(new Query(where("_id").is(responseId)), new Update().unset("answers.q4"),
                SurveyResponse.class).block();

        submit(survey, user).expectStatus().isBadRequest();   // không có bản sao: thiếu q4

        submitWithCopy(survey, user, """
                {"q1": {"value": "B", "seq": 1}, "q4": {"value": 5, "seq": 1}}""")
                .expectStatus().isOk()
                .expectBody()
                .jsonPath("$.status").isEqualTo("SUBMITTED")
                .jsonPath("$.answers.q4.value").isEqualTo(5);
    }

    // ------------------------------------------------------------------ nộp bài chờ hàng đợi

    /**
     * Consumer chậm: câu đã được nhận (200) nhưng chưa xuống MongoDB khi người dùng bấm nộp. Giả lập bằng một bản ghi bị
     * consumer đã chết giữ: chỉ được ghi sau khi reclaim (500ms trong profile test). Nộp KHÔNG kèm bản sao (như job nộp
     * hộ) vẫn có câu đó, vì nộp bài chờ hàng đợi ghi xong mọi câu nhận trước lúc nộp rồi mới đọc MongoDB.
     */
    @Test
    void submit_waitsForAnswersStillInTheQueue() {
        String survey = createOpenSurvey("Consumer chậm");
        String user = newUser();
        start(survey, user).expectStatus().isOk();
        answer(survey, user, "q1", "\"B\"", 1).expectStatus().isOk();
        String responseId = SurveyResponse.idOf(survey, user);

        redis.execute(ADD_AND_ABANDON, List.of(STREAM), List.of(responseId, "q4", "1", "4",
                String.valueOf(System.currentTimeMillis()), GROUP)).blockLast();

        // q4 (bắt buộc) chưa có trong MongoDB lúc bấm nộp. Không chờ hàng đợi thì sẽ là 400 "chưa trả lời câu bắt buộc".
        submit(survey, user).expectStatus().isOk()
                .expectBody()
                .jsonPath("$.status").isEqualTo("SUBMITTED")
                .jsonPath("$.answers.q1.value").isEqualTo("B")
                .jsonPath("$.answers.q4.value").isEqualTo(4);
    }

    /** Request lạc vẫn nhận 200 ("đã nhận"), nhưng điều kiện trong câu update của consumer chặn, không ghi gì. */
    @Test
    void lateRequests_areAccepted_butNeverWritten() {
        String survey = createOpenSurvey("Request lạc");
        String user = newUser();
        start(survey, user).expectStatus().isOk();
        answer(survey, user, "q1", "\"C\"", 1).expectStatus().isOk();
        answer(survey, user, "q4", "4", 1).expectStatus().isOk();
        submit(survey, user).expectStatus().isOk();

        // Sau khi nộp: tab cũ còn gửi lưu.
        answer(survey, user, "q1", "\"A\"", 2).expectStatus().isOk().expectBody().jsonPath("$.saved").isEqualTo(true);
        awaitWritten();

        SurveyResponse saved = stored(survey, user);
        assertThat(saved.status()).isEqualTo(ResponseStatus.SUBMITTED);
        assertThat(saved.answersOrEmpty().get("q1").value()).isEqualTo("C");
        assertThat(saved.answersOrEmpty().get("q1").seq()).isEqualTo(1);
    }

    /** Chỉ còn stream trên Redis: không có key nào khác theo từng bài làm. */
    @Test
    void autosave_keepsNoPerResponseStateInRedis() {
        String survey = createOpenSurvey("Không bản nháp");
        String user = newUser();
        start(survey, user).expectStatus().isOk();
        answer(survey, user, "q1", "\"A\"", 1).expectStatus().isOk();

        String responseId = SurveyResponse.idOf(survey, user);
        assertThat(redis.keys("*" + responseId + "*").collectList().block()).isEmpty();
    }
}
