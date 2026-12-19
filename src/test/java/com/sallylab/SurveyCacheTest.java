package com.sallylab;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sallylab.survey.Survey;
import com.sallylab.survey.SurveyCache;
import com.sallylab.survey.SurveyStatus;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.http.MediaType;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.data.mongodb.core.query.Criteria.where;

/**
 * Luồng ĐỌC NHIỀU: Caffeine → Redis → MongoDB. Nội dung bất biến khi đã mở; bản trên Redis do admin ghi lúc mở/đóng.
 */
class SurveyCacheTest extends IntegrationTestBase {

    @Autowired SurveyCache surveyCache;
    @Autowired ObjectMapper json;

    private static final String NEW_CONTENT = """
            {"title": "Tên mới", "questions": [
              {"id": "q1", "type": "SINGLE_CHOICE", "text": "Bạn chọn gì?", "required": true, "options": ["A", "B"]}
            ]}""";

    @Test
    void openSurvey_isServedFromCache_evenAfterItIsGoneFromTheDatabase() {
        String id = createOpenSurvey("Khảo sát cache");
        // Mở khảo sát đã nạp sẵn cache (warm-up). Xóa thẳng trong DB, KHÔNG qua API: cache không biết.
        mongo.remove(new Query(where("_id").is(id)), Survey.class).block();

        // Vẫn đọc được: request không chạm DB.
        web.get().uri("/surveys/{id}", id).exchange()
                .expectStatus().isOk()
                .expectBody().jsonPath("$.title").isEqualTo("Khảo sát cache");
    }

    @Test
    void openSurvey_cannotBeEdited_soCachedCopiesAreNeverStale() {
        String id = createOpenSurvey("Tên cũ");

        web.put().uri("/admin/surveys/{id}", id).contentType(MediaType.APPLICATION_JSON).bodyValue(NEW_CONTENT)
                .exchange().expectStatus().isEqualTo(409);

        web.get().uri("/surveys/{id}", id).exchange()
                .expectStatus().isOk()
                .expectBody().jsonPath("$.title").isEqualTo("Tên cũ");
    }

    @Test
    void draftSurvey_canBeEdited_andIsFrozenOnceOpened() {
        JsonNode created = web.post().uri("/admin/surveys").contentType(MediaType.APPLICATION_JSON).bodyValue("""
                        {"title": "Bản nháp", "questions": [
                          {"id": "q1", "type": "TEXT", "text": "Góp ý", "required": false}
                        ]}""")
                .exchange().expectStatus().isCreated()
                .expectBody(JsonNode.class).returnResult().getResponseBody();
        String id = created.get("id").asText();

        web.put().uri("/admin/surveys/{id}", id).contentType(MediaType.APPLICATION_JSON).bodyValue(NEW_CONTENT)
                .exchange().expectStatus().isOk();
        web.post().uri("/admin/surveys/{id}/open", id).exchange().expectStatus().isOk();

        web.get().uri("/surveys/{id}", id).exchange()
                .expectStatus().isOk()
                .expectBody()
                .jsonPath("$.title").isEqualTo("Tên mới")
                .jsonPath("$.status").isEqualTo("OPEN");
        web.put().uri("/admin/surveys/{id}", id).contentType(MediaType.APPLICATION_JSON).bodyValue(NEW_CONTENT)
                .exchange().expectStatus().isEqualTo(409);
    }

    @Test
    void closingASurvey_isSeenImmediately_byTheInstanceThatClosedIt() {
        String id = createOpenSurvey("Đóng khảo sát");
        String user = newUser();
        start(id, user).expectStatus().isOk();

        web.post().uri("/admin/surveys/{id}/close", id).exchange().expectStatus().isOk();

        // Instance này bỏ bản cache của mình ngay khi đóng. (Instance khác thấy sau tối đa TTL của cache.)
        answer(id, user, "q1", "\"A\"", 1).expectStatus().isEqualTo(409);
    }

    @Test
    void unknownSurvey_isCachedAsNotFound_toProtectTheDatabase() {
        String id = UUID.randomUUID().toString().replace("-", "").substring(0, 12);
        web.get().uri("/surveys/{id}", id).exchange().expectStatus().isNotFound();

        // Khảo sát xuất hiện trong DB ngay sau đó, nhưng kết quả "không có" đang được cache: vẫn 404 mà không đọc DB
        // (chống penetration: gọi lại id rác không xuống DB nữa, cho tới khi hết TTL).
        mongo.insert(new Survey(id, "Xuất hiện sau", SurveyStatus.OPEN, 1, List.of(), Instant.now(), null)).block();
        web.get().uri("/surveys/{id}", id).exchange().expectStatus().isNotFound();
    }

    @Test
    void openingASurvey_publishesItToRedis_rightAway() {
        String id = createOpenSurvey("Phát hành");

        JsonNode published = redisCopy(id);
        assertThat(published.get("status").asText()).isEqualTo("OPEN");
        assertThat(published.get("title").asText()).isEqualTo("Phát hành");
        assertThat(redis.getExpire("survey:" + id).block()).isPositive();
    }

    @Test
    void whenCaffeineMisses_theSurveyIsReadFromRedis_notMongo() {
        String id = createOpenSurvey("Đọc từ Redis");
        // Giả lập instance mới (Caffeine trống) trong lúc MongoDB không có dữ liệu (xóa thẳng trong DB).
        mongo.remove(new Query(where("_id").is(id)), Survey.class).block();
        surveyCache.evict(id);

        web.get().uri("/surveys/{id}", id).exchange()
                .expectStatus().isOk()
                .expectBody().jsonPath("$.title").isEqualTo("Đọc từ Redis");
    }

    @Test
    void whenRedisLosesTheCopy_theSurveyIsReadFromMongo() {
        String id = createOpenSurvey("Redis mất bản");
        redis.delete("survey:" + id).block();
        surveyCache.evict(id);

        web.get().uri("/surveys/{id}", id).exchange()
                .expectStatus().isOk()
                .expectBody().jsonPath("$.title").isEqualTo("Redis mất bản");
        // Đường đọc KHÔNG ghi lại Redis: chỉ admin ghi, để không có cuộc đua ghi đè bản cũ.
        assertThat(redis.hasKey("survey:" + id).block()).isFalse();
    }

    @Test
    void closingASurvey_overwritesTheRedisCopy() {
        String id = createOpenSurvey("Đóng thì ghi lại");
        web.post().uri("/admin/surveys/{id}/close", id).exchange().expectStatus().isOk();

        assertThat(redisCopy(id).get("status").asText()).isEqualTo("CLOSED");
    }

    @Test
    void anOlderVersion_neverOverwritesANewerCopy() {
        String id = createOpenSurvey("Thứ tự ghi");
        web.post().uri("/admin/surveys/{id}/close", id).exchange().expectStatus().isOk();
        JsonNode closed = redisCopy(id);

        // Lệnh "mở" (version cũ hơn) đến Redis SAU lệnh "đóng": bị bỏ qua.
        Survey staleOpen = new Survey(id, "Thứ tự ghi", SurveyStatus.OPEN, closed.get("version").asInt() - 1,
                List.of(), Instant.now(), null);
        surveyCache.publish(staleOpen).block();

        assertThat(redisCopy(id).get("status").asText()).isEqualTo("CLOSED");
    }

    @Test
    void draftSurvey_isNotPublishedToRedis() {
        JsonNode created = web.post().uri("/admin/surveys").contentType(MediaType.APPLICATION_JSON).bodyValue("""
                        {"title": "Chưa phát hành", "questions": [
                          {"id": "q1", "type": "TEXT", "text": "Góp ý", "required": false}
                        ]}""")
                .exchange().expectStatus().isCreated()
                .expectBody(JsonNode.class).returnResult().getResponseBody();
        String id = created.get("id").asText();
        web.put().uri("/admin/surveys/{id}", id).contentType(MediaType.APPLICATION_JSON).bodyValue(NEW_CONTENT)
                .exchange().expectStatus().isOk();

        assertThat(redis.hasKey("survey:" + id).block()).isFalse();
    }

    private JsonNode redisCopy(String id) {
        String value = redis.opsForValue().get("survey:" + id).block();
        assertThat(value).as("bản khảo sát trên Redis").isNotNull();
        try {
            return json.readTree(value);
        } catch (Exception e) {
            throw new AssertionError(e);
        }
    }
}
