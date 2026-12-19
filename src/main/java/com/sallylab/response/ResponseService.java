package com.sallylab.response;

import com.sallylab.config.SallyProperties;
import com.sallylab.stats.StatsCounter;
import com.sallylab.survey.Question;
import com.sallylab.survey.Survey;
import com.sallylab.survey.SurveyCache;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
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
import java.util.ArrayList;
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
 *
 * <h2>Hai chế độ lưu câu trả lời ({@code sally.autosave.mode})</h2>
 * <ul>
 *   <li><b>direct:</b> mỗi lần lưu là một câu update có điều kiện trên MongoDB.</li>
 *   <li><b>buffered:</b> kiểm tra seq và ghi bản nháp + stream trên Redis bằng một script Lua, trả lời ngay;
 *       {@link AnswerStreamConsumer} gom thành bulkWrite. Đọc bài làm thì gộp MongoDB với bản nháp. Nộp bài thì khóa
 *       bản nháp, ĐẨY HẾT câu trong bản nháp xuống MongoDB, rồi mới đổi trạng thái.</li>
 * </ul>
 * Cả hai chế độ chạy chung một bộ test hành vi (ResponseFlowTest và DirectResponseFlowTest).
 */
@Service
public class ResponseService {

    private static final Logger log = LoggerFactory.getLogger(ResponseService.class);

    private final ReactiveMongoTemplate mongo;
    private final SurveyCache surveys;
    private final StatsCounter counter;
    private final AnswerWrites writes;
    private final AnswerDraft draft;
    private final boolean buffered;

    public ResponseService(ReactiveMongoTemplate mongo, SurveyCache surveys, StatsCounter counter, AnswerWrites writes,
                           AnswerDraft draft, SallyProperties props) {
        this.mongo = mongo;
        this.surveys = surveys;
        this.counter = counter;
        this.writes = writes;
        this.draft = draft;
        this.buffered = props.autosave().buffered();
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
                    .then(mongo.findById(id, SurveyResponse.class))
                    // buffered: tạo bản nháp nếu chưa có, rồi trả bài làm đã gộp bản nháp (mở lại bài dở).
                    .flatMap(saved -> buffered ? draft.rehydrate(saved).then(draft.merge(saved)) : Mono.just(saved));
        });
    }

    /** Bài làm hiện tại. buffered: gộp các câu trong bản nháp mà MongoDB chưa kịp có (người dùng thấy câu vừa chọn). */
    public Mono<SurveyResponse> find(String surveyId, String userId) {
        return findInMongo(surveyId, userId).flatMap(saved -> buffered ? draft.merge(saved) : Mono.just(saved));
    }

    private Mono<SurveyResponse> findInMongo(String surveyId, String userId) {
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
            AnswerUpdate update = new AnswerUpdate(id, questionId, value, request.seq(), Instant.now());
            Mono<SaveResult> saved = buffered ? saveToDraft(update) : saveToMongo(update);
            return saved.flatMap(result -> result.saved()
                    ? counter.answerSaved(surveyId).thenReturn(result)
                    : Mono.just(result));
        });
    }

    private Mono<SaveResult> saveToMongo(AnswerUpdate update) {
        return writes.applyOne(update).flatMap(saved -> saved
                ? Mono.just(new SaveResult(true, update.seq()))
                : explainNotSaved(update.responseId(), update.questionId()));
    }

    /**
     * Một lệnh Redis (script Lua) làm cả: kiểm tra trạng thái, kiểm tra seq, ghi bản nháp, đẩy vào stream.
     * Không có bản nháp (chưa bắt đầu, bản nháp hết hạn, Redis mất dữ liệu) thì dựng lại từ MongoDB rồi thử lại một lần.
     *
     * <p><b>Redis lỗi thì ghi thẳng MongoDB</b> (như chế độ direct): chậm hơn nhưng người dùng vẫn lưu được bài. An toàn
     * vì điều kiện seq nằm trong câu update của MongoDB: khi Redis trở lại, bản ghi cũ còn trong stream hay bản nháp cũ
     * có seq nhỏ hơn đều không đè được câu đã ghi thẳng.
     */
    private Mono<SaveResult> saveToDraft(AnswerUpdate update) {
        return trySaveToDraft(update)
                .onErrorResume(e -> !(e instanceof ResponseStatusException), e -> {
                    log.warn("Không ghi được bản nháp trên Redis, ghi thẳng MongoDB: {}", e.toString());
                    return saveToMongo(update);
                });
    }

    private Mono<SaveResult> trySaveToDraft(AnswerUpdate update) {
        return draft.save(update)
                .flatMap(code -> code == AnswerDraft.NO_DRAFT
                        ? rehydrateFromMongo(update.responseId()).then(draft.save(update))
                        : Mono.just(code))
                .flatMap(code -> {
                    if (code == AnswerDraft.SAVED) {
                        return Mono.just(new SaveResult(true, update.seq()));
                    }
                    if (code == AnswerDraft.NO_DRAFT) {
                        return Mono.error(notStarted());
                    }
                    if (code == AnswerDraft.LOCKED) {
                        return Mono.error(new ResponseStatusException(HttpStatus.CONFLICT, "Bài đã nộp, không sửa được"));
                    }
                    return Mono.just(new SaveResult(false, code));   // request cũ: code là seq đang lưu
                });
    }

    /** Dựng bản nháp từ MongoDB. Chưa có bài làm thì báo 409 (chưa bắt đầu). */
    private Mono<Void> rehydrateFromMongo(String responseId) {
        return mongo.findById(responseId, SurveyResponse.class)
                .switchIfEmpty(Mono.error(ResponseService::notStarted))
                .flatMap(draft::rehydrate);
    }

    private static ResponseStatusException notStarted() {
        return new ResponseStatusException(HttpStatus.CONFLICT,
                "Chưa bắt đầu làm khảo sát: gọi POST /surveys/{id}/responses trước");
    }

    /**
     * Nộp bài: IN_PROGRESS -> SUBMITTED bằng một câu findAndModify có điều kiện. Nộp lại (bấm 2 lần, mạng gửi lại)
     * trả về kết quả cũ, KHÔNG đếm thêm: chỉ request làm đổi trạng thái mới đếm.
     *
     * <p><b>Đối chiếu đầu-cuối:</b> client có thể gửi kèm bản sao câu trả lời nó đang giữ ({@link SubmitRequest}).
     * Trước khi đổi trạng thái, các câu đó được ghi xuống MongoDB bằng CÙNG điều kiện seq như autosave: câu server chưa
     * có (mất cùng Redis, request lưu bị 429/503 mà client chưa gửi lại) thì được bổ sung; câu server đã có bản mới hơn
     * hoặc bằng thì giữ nguyên. Bản sao được kiểm tra hợp lệ TRƯỚC khi khóa bản nháp: sai thì 400, bài không bị khóa.
     */
    public Mono<SurveyResponse> submit(String surveyId, String userId, SubmitRequest request) {
        return openSurvey(surveyId).flatMap(survey -> {
            List<AnswerUpdate> fromClient = clientCopy(survey, SurveyResponse.idOf(surveyId, userId), request);
            return buffered
                    ? submitBuffered(survey, surveyId, userId, fromClient)
                    : writes.applyAll(fromClient).then(submitInMongo(survey, surveyId, userId));
        });
    }

    /** Kiểm tra và chuẩn hóa bản sao của client giống hệt lúc autosave. Câu hỏi lạ, giá trị sai, seq &lt; 1: 400. */
    private static List<AnswerUpdate> clientCopy(Survey survey, String responseId, SubmitRequest request) {
        if (request == null) {
            return List.of();
        }
        Instant now = Instant.now();
        List<AnswerUpdate> updates = new ArrayList<>();
        request.answersOrEmpty().forEach((questionId, answer) -> {
            // Chỉ nhận mã câu hỏi có trong định nghĩa khảo sát: mã này được ghép vào đường dẫn trường MongoDB.
            Question question = survey.question(questionId).orElseThrow(() ->
                    new ResponseStatusException(HttpStatus.BAD_REQUEST, "Không có câu hỏi " + questionId));
            if (answer == null || answer.value() == null || answer.value().isNull() || answer.seq() < 1) {
                throw new ResponseStatusException(HttpStatus.BAD_REQUEST,
                        "Câu " + questionId + ": cần value và seq >= 1");
            }
            Object value = AnswerValidator.normalize(question, answer.value());
            updates.add(new AnswerUpdate(responseId, questionId, value, answer.seq(), now));
        });
        return updates;
    }

    /**
     * buffered: (1) khóa bản nháp, từ đây mọi lần lưu câu bị từ chối; (2) đẩy HẾT câu trong bản nháp, cùng bản sao
     * của client, xuống MongoDB, không chờ consumer; (3) đổi trạng thái trên MongoDB như chế độ direct. Lỗi ở bất kỳ
     * bước nào (thiếu câu bắt buộc, MongoDB lỗi) thì mở khóa để người dùng sửa tiếp.
     *
     * <p>Bản ghi của bài này còn nằm trong stream sẽ được consumer ghi sau, nhưng điều kiện {@code IN_PROGRESS} làm chúng
     * khớp 0 document: không sửa được bài đã nộp. Chúng cũng đã được bước (2) ghi rồi.
     */
    private Mono<SurveyResponse> submitBuffered(Survey survey, String surveyId, String userId,
                                                List<AnswerUpdate> fromClient) {
        String id = SurveyResponse.idOf(surveyId, userId);
        return draft.freeze(id)
                .flatMap(code -> code == -1
                        ? mongo.findById(id, SurveyResponse.class)
                                .flatMap(saved -> draft.rehydrate(saved).then(draft.freeze(id)))
                                .defaultIfEmpty(-1L)
                        : Mono.just(code))
                .flatMap(code -> {
                    if (code == 2) {
                        return findInMongo(surveyId, userId);   // đã nộp từ trước: trả lại kết quả cũ
                    }
                    if (code == -1) {
                        return findInMongo(surveyId, userId);   // chưa bắt đầu: 404 như chế độ direct
                    }
                    // Bản nháp và bản sao của client chung MỘT bulkWrite; trùng câu thì giữ seq lớn hơn.
                    return draft.answers(id)
                            .flatMap(drafts -> {
                                List<AnswerUpdate> all = new ArrayList<>(drafts);
                                all.addAll(fromClient);
                                return writes.applyAll(all);
                            })
                            .then(submitInMongo(survey, surveyId, userId))
                            .flatMap(submitted -> draft.markSubmitted(id).thenReturn(submitted))
                            .onErrorResume(e -> draft.unfreeze(id).then(Mono.error(e)));
                });
    }

    private Mono<SurveyResponse> submitInMongo(Survey survey, String surveyId, String userId) {
        return findInMongo(surveyId, userId).flatMap(current -> {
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
                    .switchIfEmpty(Mono.defer(() -> findInMongo(surveyId, userId)));
        });
    }

    // ------------------------------------------------------------------ hỗ trợ

    /** Đường hiếm: câu update khớp 0 document. Đọc lại để biết vì sao. */
    private Mono<SaveResult> explainNotSaved(String id, String questionId) {
        return mongo.findById(id, SurveyResponse.class)
                .switchIfEmpty(Mono.error(ResponseService::notStarted))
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
