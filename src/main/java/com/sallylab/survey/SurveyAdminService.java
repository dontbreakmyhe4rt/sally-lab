package com.sallylab.survey;

import com.sallylab.reward.RewardService;
import org.springframework.data.mongodb.core.FindAndModifyOptions;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.web.server.ResponseStatusException;
import reactor.core.publisher.Mono;

import java.time.Instant;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;

import static org.springframework.data.mongodb.core.query.Criteria.where;

/**
 * Tạo, sửa, mở, đóng khảo sát. Đây là luồng ÍT, nên đọc/ghi thẳng MongoDB.
 * Mọi thay đổi đều theo đúng thứ tự cache-aside: cập nhật DB trước, xóa cache sau ({@link SurveyCache#invalidate}).
 */
@Service
public class SurveyAdminService {

    private final ReactiveMongoTemplate mongo;
    private final SurveyCache cache;
    private final RewardService rewards;

    public SurveyAdminService(ReactiveMongoTemplate mongo, SurveyCache cache, RewardService rewards) {
        this.mongo = mongo;
        this.cache = cache;
        this.rewards = rewards;
    }

    public Mono<Survey> create(SurveyRequest request) {
        // Mono.defer: lỗi kiểm tra dữ liệu (toQuestions ném exception) đi theo luồng reactive, không ném ngay khi gọi hàm.
        return Mono.defer(() -> {
            List<Question> questions = toQuestions(request);
            String id = UUID.randomUUID().toString().replace("-", "").substring(0, 12);
            Survey survey = new Survey(id, request.title(), SurveyStatus.DRAFT, 1, questions, Instant.now(),
                    request.rewardQuota());
            // Không cần xóa cache: id mới. (Nếu trước đó ai gọi id này, cache "không tồn tại" chỉ sống 30 giây.)
            return mongo.insert(survey);
        });
    }

    public Mono<Survey> update(String id, SurveyRequest request) {
        return Mono.defer(() -> modify(id, new Update()
                .set("title", request.title())
                .set("questions", toQuestions(request))
                // Đổi số suất sau khi đã mở không có tác dụng: số suất còn lại trên Redis chỉ khởi tạo một lần (RewardService).
                .set("rewardQuota", request.rewardQuota())
                .set("updatedAt", Instant.now())
                .inc("version", 1)));
    }

    /** Mở khảo sát, nạp sẵn cache và số suất quà, để đợt truy cập đầu tiên không dồn xuống DB. */
    public Mono<Survey> open(String id) {
        return modify(id, statusUpdate(SurveyStatus.OPEN))
                .flatMap(survey -> cache.warmUp(id).then(rewards.prepare(survey)).thenReturn(survey));
    }

    public Mono<Survey> close(String id) {
        return modify(id, statusUpdate(SurveyStatus.CLOSED));
    }

    private Mono<Survey> modify(String id, Update update) {
        return mongo.findAndModify(new Query(where("_id").is(id)), update,
                        FindAndModifyOptions.options().returnNew(true), Survey.class)
                .switchIfEmpty(Mono.error(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Không có khảo sát " + id)))
                .flatMap(survey -> cache.invalidate(id).thenReturn(survey));
    }

    private static Update statusUpdate(SurveyStatus status) {
        return new Update().set("status", status).set("updatedAt", Instant.now()).inc("version", 1);
    }

    private static List<Question> toQuestions(SurveyRequest request) {
        Set<String> ids = new HashSet<>();
        return request.questions().stream().map(q -> {
            if (!ids.add(q.id())) {
                throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Trùng mã câu hỏi: " + q.id());
            }
            boolean choice = q.type() == QuestionType.SINGLE_CHOICE || q.type() == QuestionType.MULTI_CHOICE;
            List<String> options = q.options() == null ? List.of() : List.copyOf(q.options());
            if (choice && options.isEmpty()) {
                throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Câu " + q.id() + " cần có lựa chọn");
            }
            if (choice && new HashSet<>(options).size() != options.size()) {
                throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Câu " + q.id() + " có lựa chọn trùng nhau");
            }
            return new Question(q.id(), q.type(), q.text(), q.required(), choice ? options : List.of());
        }).toList();
    }
}
