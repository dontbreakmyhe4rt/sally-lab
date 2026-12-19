package com.sallylab;

import com.fasterxml.jackson.databind.JsonNode;
import com.sallylab.response.SurveyResponse;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.reactive.AutoConfigureWebTestClient;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.http.MediaType;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.reactive.server.WebTestClient;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.MongoDBContainer;
import org.testcontainers.utility.DockerImageName;

import java.time.Instant;
import java.util.UUID;

import static org.springframework.data.mongodb.core.query.Criteria.where;

/**
 * Nền chung cho test tích hợp: ứng dụng đầy đủ + MongoDB và Redis THẬT (Testcontainers, cần Docker).
 *
 * <p>Container khởi động MỘT lần cho mọi class test (khối static), để Spring dùng lại một context.
 * Mỗi test tạo khảo sát và người dùng riêng nên không ảnh hưởng nhau.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@AutoConfigureWebTestClient
@ActiveProfiles("test")
public abstract class IntegrationTestBase {

    static final MongoDBContainer MONGO = new MongoDBContainer(DockerImageName.parse("mongo:7.0"));
    static final GenericContainer<?> REDIS =
            new GenericContainer<>(DockerImageName.parse("redis:7-alpine")).withExposedPorts(6379);

    static {
        MONGO.start();
        REDIS.start();
    }

    @DynamicPropertySource
    static void connections(DynamicPropertyRegistry registry) {
        registry.add("spring.data.mongodb.uri", () -> MONGO.getReplicaSetUrl("sally_test"));
        registry.add("spring.data.redis.host", REDIS::getHost);
        registry.add("spring.data.redis.port", () -> REDIS.getMappedPort(6379));
    }

    @Autowired protected WebTestClient web;
    @Autowired protected ReactiveMongoTemplate mongo;
    @Autowired protected ReactiveStringRedisTemplate redis;

    protected static String newUser() {
        return "u-" + UUID.randomUUID().toString().substring(0, 8);
    }

    /**
     * Tạo và mở một khảo sát 4 câu, làm bài trong 1 giờ, đợt thi kéo dài mặc định ({@code sally.exam.default-window}):
     * q1 chọn một (A, B, C, bắt buộc), q2 chọn nhiều (x, y, z), q3 tự luận, q4 chấm điểm (bắt buộc).
     */
    protected String createOpenSurvey(String title) {
        return createOpenSurvey(title, 3600, null);
    }

    /** @param closesAt hạn chót của đợt thi; null thì để server lấy mặc định */
    protected String createOpenSurvey(String title, int timeLimitSeconds, Instant closesAt) {
        String id = createDraftSurvey(title, timeLimitSeconds);
        web.post().uri("/admin/surveys/{id}/open", id)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(closesAt == null ? "{}" : "{\"closesAt\": \"" + closesAt + "\"}")
                .exchange().expectStatus().isOk();
        return id;
    }

    protected String createDraftSurvey(String title, int timeLimitSeconds) {
        String body = """
                {"title": "%s", "timeLimitSeconds": %d, "questions": [
                  {"id": "q1", "type": "SINGLE_CHOICE", "text": "Bạn chọn gì?", "required": true, "options": ["A", "B", "C"]},
                  {"id": "q2", "type": "MULTI_CHOICE", "text": "Chọn nhiều", "required": false, "options": ["x", "y", "z"]},
                  {"id": "q3", "type": "TEXT", "text": "Góp ý", "required": false},
                  {"id": "q4", "type": "RATING", "text": "Chấm điểm", "required": true}
                ]}""".formatted(title, timeLimitSeconds);
        JsonNode created = web.post().uri("/admin/surveys")
                .contentType(MediaType.APPLICATION_JSON).bodyValue(body)
                .exchange().expectStatus().isCreated()
                .expectBody(JsonNode.class).returnResult().getResponseBody();
        return created.get("id").asText();
    }

    /**
     * Giả lập đồng hồ đã chạy: đặt hạn nộp của một bài làm về {@code deadline}, trên MongoDB và trên bản nháp Redis (nếu
     * có, chế độ buffered). Để test không phải chờ hết thời gian làm bài thật (tối thiểu 10 giây).
     */
    protected void setDeadline(String surveyId, String userId, Instant deadline) {
        String id = SurveyResponse.idOf(surveyId, userId);
        mongo.updateFirst(new Query(where("_id").is(id)), new Update().set("deadline", deadline), SurveyResponse.class)
                .block();
        String draft = "draft:" + id;
        if (Boolean.TRUE.equals(redis.hasKey(draft).block())) {
            redis.opsForHash().put(draft, "_deadline", String.valueOf(deadline.toEpochMilli())).block();
        }
    }

    protected SurveyResponse stored(String surveyId, String userId) {
        return mongo.findById(SurveyResponse.idOf(surveyId, userId), SurveyResponse.class).block();
    }

    protected WebTestClient.ResponseSpec start(String surveyId, String userId) {
        return web.post().uri("/surveys/{id}/responses", surveyId).header("X-User-Id", userId).exchange();
    }

    protected WebTestClient.ResponseSpec answer(String surveyId, String userId, String questionId, String valueJson, long seq) {
        return web.put().uri("/surveys/{id}/responses/answers/{qid}", surveyId, questionId)
                .header("X-User-Id", userId)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{\"value\": " + valueJson + ", \"seq\": " + seq + "}")
                .exchange();
    }

    protected WebTestClient.ResponseSpec submit(String surveyId, String userId) {
        return web.post().uri("/surveys/{id}/responses/submit", surveyId).header("X-User-Id", userId).exchange();
    }

    /**
     * Nộp bài kèm bản sao câu trả lời client đang giữ.
     *
     * @param answersJson nội dung của trường {@code answers}, ví dụ {@code {"q4": {"value": 5, "seq": 1}}}
     */
    protected WebTestClient.ResponseSpec submitWithCopy(String surveyId, String userId, String answersJson) {
        return web.post().uri("/surveys/{id}/responses/submit", surveyId).header("X-User-Id", userId)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{\"answers\": " + answersJson + "}")
                .exchange();
    }
}
