package com.sallylab.survey;

import com.sallylab.config.ExamProperties;
import com.sallylab.response.ResponseStatus;
import com.sallylab.response.SurveyResponse;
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
 *
 * <p><b>Hạn chót đặt một lần lúc mở:</b> chỉ mở được từ DRAFT, và {@code closesAt} không đổi sau đó (trừ đóng tay khẩn
 * cấp). Vì vậy bản đã mở là bất biến hoàn toàn và hết giờ thì tự đóng theo đồng hồ.
 */
@Service
public class SurveyAdminService {

    private final ReactiveMongoTemplate mongo;
    private final SurveyCache cache;
    private final ExamProperties exam;

    public SurveyAdminService(ReactiveMongoTemplate mongo, SurveyCache cache, ExamProperties exam) {
        this.mongo = mongo;
        this.cache = cache;
        this.exam = exam;
    }

    public Mono<Survey> create(SurveyRequest request) {
        // Mono.defer: lỗi kiểm tra dữ liệu (toQuestions ném exception) đi theo luồng reactive, không ném ngay khi gọi hàm.
        return Mono.defer(() -> {
            List<Question> questions = toQuestions(request);
            String id = UUID.randomUUID().toString().replace("-", "").substring(0, 12);
            Survey survey = new Survey(id, request.title(), SurveyStatus.DRAFT, 1, questions, Instant.now(),
                    request.timeLimitSeconds(), null);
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
                    .set("timeLimitSeconds", request.timeLimitSeconds())
                    .set("updatedAt", Instant.now())
                    .inc("version", 1);
            return mongo.findAndModify(draftOnly(id), update, FindAndModifyOptions.options().returnNew(true), Survey.class)
                    .switchIfEmpty(Mono.defer(() -> conflictOrNotFound(id,
                            "Khảo sát đã mở thì không sửa được nội dung: hãy tạo khảo sát mới")))
                    // Bản nháp KHÔNG được ghi Redis (chưa phát hành). Nó có thể nằm trong Caffeine (ai đó mở link trước
                    // giờ mở): vô hại, DRAFT không nhận câu trả lời, hết TTL thì tự nạp lại. Bỏ bản ở instance này để
                    // admin xem lại thấy ngay.
                    .doOnNext(saved -> cache.evict(id));
        });
    }

    /**
     * Phát hành khảo sát, CHỈ từ DRAFT: đặt {@code closesAt} (một lần, không đổi nữa), ghi MongoDB, ghi bản đã mở vào
     * Redis ({@link SurveyCache#publish}), nạp sẵn Caffeine của instance này, để đợt truy cập đầu tiên không dồn xuống DB.
     * Từ đây cả document bất biến. Instance khác thấy trạng thái OPEN sau tối đa {@code sally.cache.survey-ttl} (5 giây),
     * và nạp từ Redis. Đã mở hoặc đã đóng: 409.
     *
     * @param closesAt hạn chót của đợt thi; null thì lấy {@code sally.exam.default-window} tính từ bây giờ
     */
    public Mono<Survey> open(String id, Instant closesAt) {
        return Mono.defer(() -> {
            Instant now = Instant.now();
            Instant deadline = closesAt == null ? now.plus(exam.defaultWindow()) : closesAt;
            if (!deadline.isAfter(now) || deadline.isAfter(now.plus(exam.maxWindow()))) {
                return Mono.error(new ResponseStatusException(HttpStatus.BAD_REQUEST,
                        "closesAt phải sau bây giờ và không quá " + exam.maxWindow()));
            }
            Update update = statusUpdate(SurveyStatus.OPEN, now).set("closesAt", deadline);
            return mongo.findAndModify(draftOnly(id), update, FindAndModifyOptions.options().returnNew(true), Survey.class)
                    .switchIfEmpty(Mono.defer(() -> conflictOrNotFound(id, "Khảo sát đã mở hoặc đã đóng")))
                    .flatMap(survey -> cache.publish(survey).then(cache.warmUp(id)).thenReturn(survey));
        });
    }

    /**
     * Đóng tay, KHẨN CẤP (bình thường khảo sát tự đóng lúc {@code closesAt}): ghi MongoDB với {@code closesAt} rút về bây
     * giờ, rút hạn nộp của mọi bài đang làm về bây giờ (để {@code AutoSubmitter} nộp hộ sau grace), rồi xóa bản trên
     * Redis và bỏ bản Caffeine của instance này. Instance khác có thể nhận thêm câu trả lời tối đa
     * {@code sally.cache.survey-ttl} (5 giây) sau đó, vẫn trong grace.
     */
    public Mono<Survey> close(String id) {
        return Mono.defer(() -> {
            Instant now = Instant.now();
            Query openOnly = new Query(where("_id").is(id).and("status").is(SurveyStatus.OPEN));
            Update update = statusUpdate(SurveyStatus.CLOSED, now).min("closesAt", now);
            return mongo.findAndModify(openOnly, update, FindAndModifyOptions.options().returnNew(true), Survey.class)
                    .switchIfEmpty(Mono.defer(() -> conflictOrNotFound(id, "Khảo sát chưa mở hoặc đã đóng")))
                    .flatMap(survey -> cutDeadlines(id, now)
                            .then(cache.unpublish(id))
                            .thenReturn(survey));
        });
    }

    /** Một lệnh updateMulti: hiếm (chỉ khi đóng tay), và rút hạn nộp là việc phải xong trước khi báo đóng thành công. */
    private Mono<Void> cutDeadlines(String surveyId, Instant now) {
        Query inProgress = new Query(where("surveyId").is(surveyId)
                .and("status").is(ResponseStatus.IN_PROGRESS)
                .and("deadline").gt(now));
        return mongo.updateMulti(inProgress, new Update().set("deadline", now), SurveyResponse.class).then();
    }

    private static Query draftOnly(String id) {
        return new Query(where("_id").is(id).and("status").is(SurveyStatus.DRAFT));
    }

    /** Câu update có điều kiện khớp 0 document: có khảo sát thì 409, không có thì 404. */
    private Mono<Survey> conflictOrNotFound(String id, String conflict) {
        return mongo.exists(new Query(where("_id").is(id)), Survey.class)
                .flatMap(exists -> Mono.error(exists
                        ? new ResponseStatusException(HttpStatus.CONFLICT, conflict)
                        : new ResponseStatusException(HttpStatus.NOT_FOUND, "Không có khảo sát " + id)));
    }

    private static Update statusUpdate(SurveyStatus status, Instant now) {
        return new Update().set("status", status).set("updatedAt", now).inc("version", 1);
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
