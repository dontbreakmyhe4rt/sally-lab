package com.sallylab.survey;

import com.sallylab.stats.StatsCounter;
import com.sallylab.stats.StatsService;
import com.sallylab.stats.StatsView;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;
import reactor.core.publisher.Mono;

/**
 * API khảo sát.
 * <ul>
 *   <li>{@code /surveys/**}: người làm khảo sát. Luồng NÓNG: đọc qua cache, đếm lượt xem trên Redis.</li>
 *   <li>{@code /admin/surveys/**}: người tạo khảo sát. Luồng ít, đi thẳng DB. Nội dung chỉ sửa được lúc DRAFT.</li>
 * </ul>
 * Lab không làm xác thực: người dùng được nhận diện bằng header {@code X-User-Id}.
 */
@RestController
public class SurveyController {

    private final SurveyCache cache;
    private final SurveyAdminService admin;
    private final StatsCounter counter;
    private final StatsService stats;

    public SurveyController(SurveyCache cache, SurveyAdminService admin, StatsCounter counter, StatsService stats) {
        this.cache = cache;
        this.admin = admin;
        this.counter = counter;
        this.stats = stats;
    }

    // ------------------------------------------------------------------ người làm khảo sát

    /** Mở form. Mỗi lần gọi là một lượt xem; có X-User-Id thì tính thêm người xem duy nhất. */
    @GetMapping("/surveys/{id}")
    public Mono<Survey> get(@PathVariable String id,
                            @RequestHeader(value = "X-User-Id", required = false) String userId) {
        return cache.get(id)
                .switchIfEmpty(Mono.error(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Không có khảo sát " + id)))
                .flatMap(survey -> counter.viewed(id, userId).thenReturn(survey));
    }

    @GetMapping("/surveys/{id}/stats")
    public Mono<StatsView> stats(@PathVariable String id) {
        return stats.get(id);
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

    @PostMapping("/admin/surveys/{id}/open")
    public Mono<Survey> open(@PathVariable String id) {
        return admin.open(id);
    }

    @PostMapping("/admin/surveys/{id}/close")
    public Mono<Survey> close(@PathVariable String id) {
        return admin.close(id);
    }

    /** Tính lại bộ đếm started/submitted từ dữ liệu gốc (bảng responses). Xem StatsService#rebuild. */
    @PostMapping("/admin/surveys/{id}/stats/rebuild")
    public Mono<StatsView> rebuildStats(@PathVariable String id) {
        return stats.rebuild(id);
    }
}
