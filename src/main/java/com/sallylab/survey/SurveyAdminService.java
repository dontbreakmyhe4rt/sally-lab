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
 *
 * <p><b>Nội dung bất biến khi đã mở:</b> chỉ sửa được lúc còn DRAFT. Đây cũng là đúng nghiệp vụ (đổi câu hỏi khi đã có
 * người trả lời làm lệch kết quả), và là thứ cho phép {@link SurveyCache} chỉ cần một tầng, không cần xóa cache khắp nơi.
 * Muốn đổi nội dung một khảo sát đã mở thì tạo khảo sát mới.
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
            // Không cần bỏ cache: id mới, ngẫu nhiên.
            return mongo.insert(survey);
        });
    }

    /**
     * Sửa nội dung, CHỈ khi còn DRAFT: điều kiện {@code status = DRAFT} nằm ngay trong câu update, nên không có khoảng
     * hở giữa "kiểm tra" và "ghi" (admin bấm mở cùng lúc với một request sửa thì chỉ một bên thắng).
     * Đã mở hoặc đã đóng: 409.
     */
    public Mono<Survey> update(String id, SurveyRequest request) {
        return Mono.defer(() -> {
            Update update = new Update()
                    .set("title", request.title())
                    .set("questions", toQuestions(request))
                    .set("rewardQuota", request.rewardQuota())
                    .set("updatedAt", Instant.now())
                    .inc("version", 1);
            Query draftOnly = new Query(where("_id").is(id).and("status").is(SurveyStatus.DRAFT));
            return mongo.findAndModify(draftOnly, update, FindAndModifyOptions.options().returnNew(true), Survey.class)
                    .switchIfEmpty(Mono.defer(() -> mongo.exists(new Query(where("_id").is(id)), Survey.class)
                            .flatMap(exists -> Mono.error(exists
                                    ? new ResponseStatusException(HttpStatus.CONFLICT,
                                            "Khảo sát đã mở thì không sửa được nội dung: hãy tạo khảo sát mới")
                                    : new ResponseStatusException(HttpStatus.NOT_FOUND, "Không có khảo sát " + id)))))
                    // Bản nháp KHÔNG được ghi Redis (chưa phát hành). Nó có thể nằm trong Caffeine (ai đó mở link trước
                    // giờ mở): vô hại, DRAFT không nhận câu trả lời, hết TTL thì tự nạp lại. Bỏ bản ở instance này để
                    // admin xem lại thấy ngay.
                    .doOnNext(saved -> cache.evict(id));
        });
    }

    /**
     * Phát hành khảo sát: ghi MongoDB, ghi ngay bản OPEN vào Redis ({@link SurveyCache#publish}), nạp sẵn Caffeine của
     * instance này và số suất quà, để đợt truy cập đầu tiên không dồn xuống DB. Từ đây nội dung bất biến.
     * Instance khác thấy trạng thái OPEN sau tối đa {@code sally.cache.survey-ttl} (5 giây), và nạp từ Redis.
     */
    public Mono<Survey> open(String id) {
        return modify(id, statusUpdate(SurveyStatus.OPEN))
                .flatMap(survey -> cache.warmUp(id).then(rewards.prepare(survey)).thenReturn(survey));
    }

    /**
     * Đóng khảo sát: ghi MongoDB rồi ghi bản CLOSED đè lên Redis. Instance khác có thể nhận thêm câu trả lời tối đa TTL
     * {@code sally.cache.survey-ttl} sau đó (xem SurveyCache).
     */
    public Mono<Survey> close(String id) {
        return modify(id, statusUpdate(SurveyStatus.CLOSED));
    }

    /** Đổi trạng thái trên MongoDB TRƯỚC, rồi ghi bản mới vào Redis và bỏ bản Caffeine của instance này. */
    private Mono<Survey> modify(String id, Update update) {
        return mongo.findAndModify(new Query(where("_id").is(id)), update,
                        FindAndModifyOptions.options().returnNew(true), Survey.class)
                .switchIfEmpty(Mono.error(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Không có khảo sát " + id)))
                .flatMap(survey -> cache.publish(survey).thenReturn(survey));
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
