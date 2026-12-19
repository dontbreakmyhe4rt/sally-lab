package com.sallylab;

import com.fasterxml.jackson.databind.JsonNode;
import com.sallylab.survey.Survey;
import com.sallylab.survey.SurveyStatus;
import org.junit.jupiter.api.Test;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.http.MediaType;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.springframework.data.mongodb.core.query.Criteria.where;

/** Luồng ĐỌC NHIỀU: định nghĩa khảo sát được phục vụ từ cache trong JVM (Caffeine); nội dung bất biến khi đã mở. */
class SurveyCacheTest extends IntegrationTestBase {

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

        // Instance này bỏ bản cache của mình ngay khi đóng. (Instance khác thấy sau tối đa sally.cache.ttl.)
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
}
