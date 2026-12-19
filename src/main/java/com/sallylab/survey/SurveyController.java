package com.sallylab.survey;

import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;
import reactor.core.publisher.Mono;

/**
 * API khảo sát.
 * <ul>
 *   <li>{@code /surveys/**}: người làm khảo sát. Luồng NÓNG: đọc qua cache.</li>
 *   <li>{@code /admin/surveys/**}: người tạo khảo sát. Luồng ít, đi thẳng DB. Nội dung chỉ sửa được lúc DRAFT; hạn chót
 *       đặt một lần lúc mở.</li>
 * </ul>
 * Lab không làm xác thực: người dùng được nhận diện bằng header {@code X-User-Id}.
 */
@RestController
public class SurveyController {

    private final SurveyCache cache;
    private final SurveyAdminService admin;

    public SurveyController(SurveyCache cache, SurveyAdminService admin) {
        this.cache = cache;
        this.admin = admin;
    }

    // ------------------------------------------------------------------ người làm khảo sát

    /** Mở form: đọc qua cache, không chạm DB. */
    @GetMapping("/surveys/{id}")
    public Mono<Survey> get(@PathVariable String id) {
        return cache.get(id)
                .switchIfEmpty(Mono.error(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Không có khảo sát " + id)));
    }

    // ------------------------------------------------------------------ quản trị

    @PostMapping("/admin/surveys")
    @ResponseStatus(HttpStatus.CREATED)
    public Mono<Survey> create(@Valid @RequestBody SurveyRequest request) {
        return admin.create(request);
    }

    @PutMapping("/admin/surveys/{id}")
    public Mono<Survey> update(@PathVariable String id, @Valid @RequestBody SurveyRequest request) {
        return admin.update(id, request);
    }

    /** Thân request không bắt buộc: {@code {"closesAt": "2026-12-20T10:00:00Z"}}. */
    @PostMapping("/admin/surveys/{id}/open")
    public Mono<Survey> open(@PathVariable String id, @RequestBody(required = false) OpenRequest request) {
        return admin.open(id, request == null ? null : request.closesAt());
    }

    /** Đóng tay khẩn cấp. Bình thường khảo sát tự đóng lúc {@code closesAt}. */
    @PostMapping("/admin/surveys/{id}/close")
    public Mono<Survey> close(@PathVariable String id) {
        return admin.close(id);
    }
}
