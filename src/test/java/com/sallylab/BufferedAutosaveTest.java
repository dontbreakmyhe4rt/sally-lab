package com.sallylab;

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

/** #1 Gom ghi: câu trả lời đi qua Redis Stream, consumer ghi MongoDB theo lô. Chế độ mặc định là buffered. */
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

    @Test
    void whenTheDraftIsLost_itIsRebuiltFromMongo_andOldRequestsAreStillRejected() {
        String survey = createOpenSurvey("Mất bản nháp");
        String user = newUser();
        start(survey, user).expectStatus().isOk();
        answer(survey, user, "q1", "\"C\"", 3).expectStatus().isOk();
        String responseId = SurveyResponse.idOf(survey, user);
        await().atMost(Duration.ofSeconds(10)).until(() -> {
            SurveyResponse saved = mongo.findById(responseId, SurveyResponse.class).block();
            return saved.answersOrEmpty().containsKey("q1");
        });

        // Giả lập bản nháp hết hạn hoặc Redis mất dữ liệu.
        redis.delete("draft:" + responseId).block();

        // Bản nháp được dựng lại từ MongoDB (seq 3), nên request cũ (seq 2) vẫn bị từ chối.
        answer(survey, user, "q1", "\"A\"", 2).expectStatus().isOk()
                .expectBody().jsonPath("$.saved").isEqualTo(false).jsonPath("$.currentSeq").isEqualTo(3);
        answer(survey, user, "q1", "\"B\"", 4).expectStatus().isOk()
                .expectBody().jsonPath("$.saved").isEqualTo(true);
    }

    /**
     * Khe hở của ghi đệm: câu đã báo "lưu thành công" nhưng mới nằm trên Redis, Redis mất dữ liệu trước khi consumer
     * ghi xuống MongoDB. Giả lập: xóa câu q4 khỏi MongoDB và xóa bản nháp. Nộp không kèm bản sao thì thiếu câu bắt buộc;
     * nộp kèm bản sao của client thì câu được bổ sung.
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
        await().atMost(Duration.ofSeconds(10)).until(() -> {
            SurveyResponse saved = mongo.findById(responseId, SurveyResponse.class).block();
            boolean inMongo = saved.answersOrEmpty().containsKey("q1") && saved.answersOrEmpty().containsKey("q4");
            boolean drained = redis.<String, String>opsForStream().range(STREAM, Range.unbounded())
                    .filter(record -> responseId.equals(record.getValue().get("rid")))
                    .hasElements().map(any -> !any).block();
            return inMongo && drained;
        });

        // Redis mất dữ liệu trước khi q4 kịp xuống MongoDB.
        mongo.updateFirst(new Query(where("_id").is(responseId)), new Update().unset("answers.q4"),
                SurveyResponse.class).block();
        redis.delete("draft:" + responseId).block();

        submit(survey, user).expectStatus().isBadRequest();   // không có bản sao: thiếu q4

        submitWithCopy(survey, user, """
                {"q1": {"value": "B", "seq": 1}, "q4": {"value": 5, "seq": 1}}""")
                .expectStatus().isOk()
                .expectBody()
                .jsonPath("$.status").isEqualTo("SUBMITTED")
                .jsonPath("$.answers.q4.value").isEqualTo(5);
    }

    // ------------------------------------------------------------------ bản nháp: dung lượng và vòng đời

    @Test
    void answersStillOnlyInTheDraft_areSubmitted_evenWithoutTheClientsCopy() {
        String survey = createOpenSurvey("Consumer chậm");
        String user = newUser();
        start(survey, user).expectStatus().isOk();
        String responseId = SurveyResponse.idOf(survey, user);

        // Giả lập consumer chậm: câu đã vào bản nháp (đã báo lưu thành công) nhưng chưa xuống MongoDB. Ghi thẳng vào
        // bản nháp, không qua stream, để consumer không ghi giúp.
        long now = System.currentTimeMillis();
        redis.<String, String>opsForHash().putAll("draft:" + responseId, Map.of(
                "a:q1", "1|" + now + "|\"B\"",
                "a:q4", "1|" + now + "|4")).block();

        // Không có bản sao (như khi job nộp hộ): các câu vẫn được ghi, lấy từ bản nháp.
        submit(survey, user).expectStatus().isOk()
                .expectBody()
                .jsonPath("$.status").isEqualTo("SUBMITTED")
                .jsonPath("$.answers.q1.value").isEqualTo("B")
                .jsonPath("$.answers.q4.value").isEqualTo(4);
    }

    @Test
    void draft_isDeletedOnSubmit_andLateSavesAreRejectedWithoutRebuildingIt() {
        String survey = createOpenSurvey("Xóa bản nháp");
        String user = newUser();
        start(survey, user).expectStatus().isOk();
        answer(survey, user, "q1", "\"A\"", 1).expectStatus().isOk();
        answer(survey, user, "q4", "3", 1).expectStatus().isOk();
        String draft = "draft:" + SurveyResponse.idOf(survey, user);

        submit(survey, user).expectStatus().isOk();
        assertThat(redis.hasKey(draft).block()).isFalse();

        // Lần lưu đến muộn: không thấy bản nháp, đọc MongoDB thấy SUBMITTED, 409, và KHÔNG dựng lại bản nháp.
        answer(survey, user, "q1", "\"B\"", 2).expectStatus().isEqualTo(409);
        assertThat(redis.hasKey(draft).block()).isFalse();
    }

    @Test
    void draft_expiresWithTheDeadline_andKeepsOneFieldPerAnswer() {
        String survey = createOpenSurvey("Vòng đời bản nháp", 600, null);
        String user = newUser();
        start(survey, user).expectStatus().isOk();
        answer(survey, user, "q1", "\"A\"", 1).expectStatus().isOk();
        answer(survey, user, "q1", "\"C\"", 2).expectStatus().isOk();
        String draft = "draft:" + SurveyResponse.idOf(survey, user);

        // Hết hạn lúc deadline (10 phút nữa) + draft-keep-after-deadline (10 phút), không phải một TTL cố định.
        assertThat(redis.getExpire(draft).block()).isBetween(Duration.ofSeconds(1180), Duration.ofSeconds(1200));
        // Mỗi câu một trường "seq|thời điểm|giá trị": 50 câu vẫn dưới ngưỡng listpack của Redis.
        Map<Object, Object> fields = redis.opsForHash().entries(draft)
                .collectMap(Map.Entry::getKey, Map.Entry::getValue).block();
        assertThat(fields).containsOnlyKeys("_status", "_deadline", "a:q1");
        assertThat((String) fields.get("a:q1")).startsWith("2|").endsWith("|\"C\"");
    }
}
