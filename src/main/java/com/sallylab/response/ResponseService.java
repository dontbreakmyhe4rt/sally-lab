package com.sallylab.response;

import com.sallylab.stats.StatsCounter;
import com.sallylab.survey.Question;
import com.sallylab.survey.Survey;
import com.sallylab.survey.SurveyCache;
import org.springframework.data.mongodb.core.FindAndModifyOptions;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.web.server.ResponseStatusException;
import reactor.core.publisher.Mono;

import java.time.Instant;
import java.util.HashMap;
import java.util.List;

import static org.springframework.data.mongodb.core.query.Criteria.where;

/**
 * Luồng GHI NHIỀU: bắt đầu làm, lưu từng câu ngay khi người dùng chọn (autosave), nộp bài.
 *
 * <p>Mọi thay đổi trạng thái là MỘT câu update CÓ ĐIỀU KIỆN trên MỘT document (giống claim trong saga-lab):
 * điều kiện nằm trong câu update nên không có khoảng hở giữa "kiểm tra" và "ghi". Khớp 0 document thì mới đọc lại
 * để biết lý do (đường hiếm), còn đường thường chỉ tốn đúng một lần ghi.
 *
 * <p>Định nghĩa khảo sát luôn lấy từ {@link SurveyCache}: mỗi lần lưu một câu đều cần biết câu hỏi và lựa chọn hợp lệ,
 * nên luồng ghi cũng là luồng đọc. Không có cache thì mỗi lần autosave thành 2 thao tác DB.
 */
@Service
public class ResponseService {

    private final ReactiveMongoTemplate mongo;
    private final SurveyCache surveys;
    private final StatsCounter counter;

    public ResponseService(ReactiveMongoTemplate mongo, SurveyCache surveys, StatsCounter counter) {
        this.mongo = mongo;
        this.surveys = surveys;
        this.counter = counter;
    }

    /**
     * Bắt đầu làm (hoặc mở lại bài đang làm dở). Gọi lại bao nhiêu lần cũng chỉ có một document và chỉ đếm một lượt
     * "bắt đầu": upsert với {@code $setOnInsert} chỉ ghi khi document chưa tồn tại, và chỉ lần thật sự tạo mới mới đếm.
     */
    public Mono<SurveyResponse> start(String surveyId, String userId) {
        return openSurvey(surveyId).flatMap(survey -> {
            String id = SurveyResponse.idOf(surveyId, userId);
            Instant now = Instant.now();
            Update update = new Update()
                    .setOnInsert("surveyId", surveyId)
                    .setOnInsert("userId", userId)
                    .setOnInsert("status", ResponseStatus.IN_PROGRESS)
                    .setOnInsert("answers", new HashMap<String, Object>())
                    .setOnInsert("startedAt", now)
                    .setOnInsert("updatedAt", now);
            return mongo.upsert(byId(id), update, SurveyResponse.class)
                    .flatMap(result -> result.getUpsertedId() != null ? counter.started(surveyId) : Mono.<Void>empty())
                    .then(mongo.findById(id, SurveyResponse.class));
        });
    }

    public Mono<SurveyResponse> find(String surveyId, String userId) {
        return mongo.findById(SurveyResponse.idOf(surveyId, userId), SurveyResponse.class)
                .switchIfEmpty(Mono.error(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Chưa bắt đầu làm khảo sát")));
    }

    /**
     * Lưu MỘT câu trả lời: một câu {@code $set answers.<qid>} có điều kiện, chỉ ghi khi:
     * <ol>
     *   <li>bài còn IN_PROGRESS (đã nộp thì không sửa được), và</li>
     *   <li>seq của request LỚN HƠN seq đang lưu của câu đó (hoặc câu đó chưa có), để request cũ đến muộn không đè
     *       request mới.</li>
     * </ol>
     * Chỉ ghi đúng trường của câu đó, không ghi lại cả document: nhẹ, và hai câu khác nhau lưu song song không đè nhau.
     */
    public Mono<SaveResult> saveAnswer(String surveyId, String userId, String questionId, SaveAnswerRequest request) {
        return openSurvey(surveyId).flatMap(survey -> {
            Question question = survey.question(questionId).orElseThrow(() ->
                    new ResponseStatusException(HttpStatus.NOT_FOUND, "Không có câu hỏi " + questionId));
            Object value = AnswerValidator.normalize(question, request.value());

            String id = SurveyResponse.idOf(surveyId, userId);
            // questionId đã được đối chiếu với định nghĩa khảo sát (chỉ chứa ký tự an toàn) nên ghép vào đường dẫn được.
            String path = "answers." + questionId;
            Query newerOnly = new Query(where("_id").is(id)
                    .and("status").is(ResponseStatus.IN_PROGRESS)
                    .orOperator(where(path + ".seq").exists(false), where(path + ".seq").lt(request.seq())));
            Instant now = Instant.now();
            Update update = new Update()
                    .set(path + ".value", value)
                    .set(path + ".seq", request.seq())
                    .set(path + ".at", now)
                    .set("updatedAt", now);

            return mongo.updateFirst(newerOnly, update, SurveyResponse.class).flatMap(result ->
                    result.getMatchedCount() == 1
                            ? counter.answerSaved(surveyId).thenReturn(new SaveResult(true, request.seq()))
                            : explainNotSaved(id, questionId));
        });
    }

    /**
     * Nộp bài: IN_PROGRESS -> SUBMITTED bằng một câu findAndModify có điều kiện. Nộp lại (bấm 2 lần, mạng gửi lại)
     * trả về kết quả cũ, KHÔNG đếm thêm: chỉ request làm đổi trạng thái mới đếm.
     */
    public Mono<SurveyResponse> submit(String surveyId, String userId) {
        return openSurvey(surveyId).flatMap(survey -> find(surveyId, userId).flatMap(current -> {
            if (current.status() == ResponseStatus.SUBMITTED) {
                return Mono.just(current);
            }
            List<String> missing = survey.questions().stream()
                    .filter(Question::required)
                    .map(Question::id)
                    .filter(qid -> !current.answersOrEmpty().containsKey(qid))
                    .toList();
            if (!missing.isEmpty()) {
                return Mono.error(new ResponseStatusException(HttpStatus.BAD_REQUEST, "Chưa trả lời câu bắt buộc: " + missing));
            }
            Instant now = Instant.now();
            Query inProgress = byId(current.id()).addCriteria(where("status").is(ResponseStatus.IN_PROGRESS));
            Update update = new Update().set("status", ResponseStatus.SUBMITTED).set("submittedAt", now).set("updatedAt", now);
            return mongo.findAndModify(inProgress, update, FindAndModifyOptions.options().returnNew(true), SurveyResponse.class)
                    .flatMap(submitted -> counter.submitted(survey, submitted).thenReturn(submitted))
                    // Thua cuộc đua với một request nộp khác cùng lúc: bài đã được nộp, trả lại trạng thái hiện tại.
                    .switchIfEmpty(Mono.defer(() -> find(surveyId, userId)));
        }));
    }

    // ------------------------------------------------------------------ hỗ trợ

    /** Đường hiếm: câu update khớp 0 document. Đọc lại để biết vì sao. */
    private Mono<SaveResult> explainNotSaved(String id, String questionId) {
        return mongo.findById(id, SurveyResponse.class)
                .switchIfEmpty(Mono.error(() -> new ResponseStatusException(HttpStatus.CONFLICT,
                        "Chưa bắt đầu làm khảo sát: gọi POST /surveys/{id}/responses trước")))
                .flatMap(response -> {
                    if (response.status() == ResponseStatus.SUBMITTED) {
                        return Mono.error(new ResponseStatusException(HttpStatus.CONFLICT, "Bài đã nộp, không sửa được"));
                    }
                    SurveyResponse.Answer current = response.answersOrEmpty().get(questionId);
                    // Còn lại: request cũ đến muộn. Không phải lỗi: bỏ qua và cho client biết seq hiện tại.
                    return Mono.just(new SaveResult(false, current == null ? 0 : current.seq()));
                });
    }

    private Mono<Survey> openSurvey(String surveyId) {
        return surveys.get(surveyId)
                .switchIfEmpty(Mono.error(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Không có khảo sát " + surveyId)))
                .flatMap(survey -> survey.isOpen()
                        ? Mono.just(survey)
                        : Mono.error(new ResponseStatusException(HttpStatus.CONFLICT, "Khảo sát không mở")));
    }

    private static Query byId(String id) {
        return new Query(Criteria.where("_id").is(id));
    }
}
