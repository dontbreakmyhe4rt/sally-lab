package com.sallylab;

import com.sallylab.survey.Survey;
import org.junit.jupiter.api.Test;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.http.MediaType;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.data.mongodb.core.query.Criteria.where;

/** Luồng ĐỌC NHIỀU: định nghĩa khảo sát được phục vụ từ cache 2 tầng. */
class SurveyCacheTest extends IntegrationTestBase {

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
    void updatingSurvey_invalidatesBothCacheLayers_immediately() {
        String id = createOpenSurvey("Tên cũ");
        web.get().uri("/surveys/{id}", id).exchange().expectBody().jsonPath("$.title").isEqualTo("Tên cũ");

        String body = """
                {"title": "Tên mới", "questions": [
                  {"id": "q1", "type": "SINGLE_CHOICE", "text": "Bạn chọn gì?", "required": true, "options": ["A", "B"]}
                ]}""";
        web.put().uri("/admin/surveys/{id}", id).contentType(MediaType.APPLICATION_JSON).bodyValue(body)
                .exchange().expectStatus().isOk();

        // Sửa DB rồi xóa cả tầng 1 (trong JVM) lẫn tầng 2 (Redis): lần đọc kế tiếp thấy ngay bản mới.
        web.get().uri("/surveys/{id}", id).exchange()
                .expectStatus().isOk()
                .expectBody()
                .jsonPath("$.title").isEqualTo("Tên mới")
                .jsonPath("$.version").isEqualTo(3);   // 1 lúc tạo, +1 khi mở, +1 khi sửa
    }

    @Test
    void unknownSurvey_isCachedAsNotFound_toProtectTheDatabase() {
        String id = "khong-ton-tai";
        web.get().uri("/surveys/{id}", id).exchange().expectStatus().isNotFound();

        // Kết quả "không có" cũng được cache (TTL ngắn): gọi lại id rác không xuống DB nữa (chống penetration).
        assertThat(redis.opsForValue().get("survey:" + id).block()).isEqualTo("__NOT_FOUND__");
        assertThat(redis.getExpire("survey:" + id).block()).isPositive();
    }
}
