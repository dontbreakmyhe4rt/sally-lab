package com.sallylab.response;

import com.sallylab.config.AutosaveProperties;
import com.sallylab.config.ExamProperties;
import com.sallylab.survey.Question;
import com.sallylab.survey.Survey;
import com.sallylab.survey.SurveyCache;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.web.server.ResponseStatusException;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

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
 *       bản nháp, ghi những câu MongoDB chưa có cùng lúc với việc đổi trạng thái (một lệnh), rồi xóa bản nháp.</li>
 * </ul>
 * Cả hai chế độ chạy chung một bộ test hành vi (ResponseFlowTest và DirectResponseFlowTest).
 *
 * <h2>Bài thi có giới hạn thời gian</h2>
 * Mỗi bài làm có {@code deadline} riêng, tính theo giờ SERVER lúc bắt đầu. Sau {@code deadline + grace}: lưu câu bị từ
 * chối (409), bản sao của client lúc nộp không được ghi, nộp bài không cần đủ câu bắt buộc (hết giờ là phải nộp).
 * Người bỏ dở thì {@link AutoSubmitter} nộp hộ. Grace dành cho request gửi trước giờ nhưng đến muộn vì mạng.
 */
@Service
public class ResponseService {

    private static final Logger log = LoggerFactory.getLogger(ResponseService.class);

    private final ReactiveMongoTemplate mongo;
    private final SurveyCache surveys;
    private final AnswerWrites writes;
    private final AnswerDraft draft;
    /** Số lần đọc lại và thử ghi khi nộp bài mà document đổi giữa chừng (hiếm). */
    private static final int SUBMIT_ATTEMPTS = 3;

    private final boolean buffered;
    private final Duration grace;

    public ResponseService(ReactiveMongoTemplate mongo, SurveyCache surveys, AnswerWrites writes,
                           AnswerDraft draft, AutosaveProperties props, ExamProperties exam) {
        this.mongo = mongo;
        this.surveys = surveys;
        this.writes = writes;
        this.draft = draft;
        this.buffered = props.buffered();
        this.grace = exam.grace();
    }

    /**
     * Bắt đầu làm (hoặc mở lại bài đang làm dở). Gọi lại bao nhiêu lần, từ bao nhiêu tab, cũng chỉ có một document:
     * upsert với {@code $setOnInsert} chỉ ghi khi document chưa tồn tại. Hạn nộp cũng chỉ ghi lần đầu, nên mở lại bài
     * không làm đồng hồ chạy lại. Trả về bài làm kèm {@code deadline} để giao diện tự đếm ngược.
     */
    public Mono<SurveyResponse> start(String surveyId, String userId) {
        Instant now = Instant.now();
        return startableSurvey(surveyId, now).flatMap(survey -> {
            String id = SurveyResponse.idOf(surveyId, userId);
            Update update = new Update()
                    .setOnInsert("surveyId", surveyId)
                    .setOnInsert("userId", userId)
                    .setOnInsert("status", ResponseStatus.IN_PROGRESS)
                    .setOnInsert("answers", new HashMap<String, Object>())
                    .setOnInsert("startedAt", now)
                    .setOnInsert("updatedAt", now)
                    .setOnInsert("deadline", survey.deadlineFor(now));
            return mongo.upsert(byId(id), update, SurveyResponse.class)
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
     *   <li>chưa quá hạn nộp + grace, và</li>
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
            Instant now = Instant.now();
            AnswerUpdate update = new AnswerUpdate(id, questionId, value, request.seq(), now);
            Instant cutoff = now.minus(grace);
            return buffered ? saveToDraft(update, cutoff) : saveToMongo(update, cutoff);
        });
    }

    private Mono<SaveResult> saveToMongo(AnswerUpdate update, Instant cutoff) {
        return writes.applyOne(update, cutoff).flatMap(saved -> saved
                ? Mono.just(new SaveResult(true, update.seq()))
                : explainNotSaved(update.responseId(), update.questionId(), cutoff));
    }

    /**
     * Một lệnh Redis (script Lua) làm cả: kiểm tra trạng thái, kiểm tra seq, ghi bản nháp, đẩy vào stream.
     * Không có bản nháp (chưa bắt đầu, bản nháp hết hạn, Redis mất dữ liệu) thì dựng lại từ MongoDB rồi thử lại một lần.
     *
     * <p><b>Redis lỗi thì ghi thẳng MongoDB</b> (như chế độ direct): chậm hơn nhưng người dùng vẫn lưu được bài. An toàn
     * vì điều kiện seq nằm trong câu update của MongoDB: khi Redis trở lại, bản ghi cũ còn trong stream hay bản nháp cũ
     * có seq nhỏ hơn đều không đè được câu đã ghi thẳng.
     */
    private Mono<SaveResult> saveToDraft(AnswerUpdate update, Instant cutoff) {
        return trySaveToDraft(update, cutoff)
                .onErrorResume(e -> !(e instanceof ResponseStatusException), e -> {
                    log.warn("Không ghi được bản nháp trên Redis, ghi thẳng MongoDB: {}", e.toString());
                    return saveToMongo(update, cutoff);
                });
    }

    private Mono<SaveResult> trySaveToDraft(AnswerUpdate update, Instant cutoff) {
        return draft.save(update, cutoff)
                .flatMap(code -> code == AnswerDraft.NO_DRAFT
                        ? rehydrateFromMongo(update.responseId()).then(draft.save(update, cutoff))
                        : Mono.just(code))
                .flatMap(code -> {
                    if (code == AnswerDraft.SAVED) {
                        return Mono.just(new SaveResult(true, update.seq()));
                    }
                    if (code == AnswerDraft.NO_DRAFT) {
                        return Mono.error(notStarted());
                    }
                    if (code == AnswerDraft.LOCKED) {
                        return Mono.error(alreadySubmitted());
                    }
                    if (code == AnswerDraft.EXPIRED) {
                        return Mono.error(expired());
                    }
                    return Mono.just(new SaveResult(false, code));   // request cũ: code là seq đang lưu
                });
    }

    /**
     * Dựng bản nháp từ MongoDB. Chưa có bài làm: 409 (chưa bắt đầu). Đã nộp: 409, không dựng lại bản nháp (bản nháp bị
     * xóa khi nộp xong; dựng lại chỉ tốn bộ nhớ cho bài đã xong).
     */
    private Mono<Void> rehydrateFromMongo(String responseId) {
        return mongo.findById(responseId, SurveyResponse.class)
                .switchIfEmpty(Mono.error(ResponseService::notStarted))
                .flatMap(saved -> saved.status() == ResponseStatus.SUBMITTED
                        ? Mono.error(alreadySubmitted())
                        : draft.rehydrate(saved));
    }

    private static ResponseStatusException alreadySubmitted() {
        return new ResponseStatusException(HttpStatus.CONFLICT, "Bài đã nộp, không sửa được");
    }

    private static ResponseStatusException expired() {
        return new ResponseStatusException(HttpStatus.CONFLICT, "Đã hết giờ làm bài");
    }

    private static ResponseStatusException notStarted() {
        return new ResponseStatusException(HttpStatus.CONFLICT,
                "Chưa bắt đầu làm khảo sát: gọi POST /surveys/{id}/responses trước");
    }

    /**
     * Nộp bài: IN_PROGRESS -> SUBMITTED bằng một câu findAndModify có điều kiện. Nộp lại (bấm 2 lần, mạng gửi lại)
     * trả về kết quả cũ, không ghi gì thêm: chỉ một request làm đổi trạng thái.
     *
     * <p><b>Đối chiếu đầu-cuối:</b> client có thể gửi kèm bản sao câu trả lời nó đang giữ ({@link SubmitRequest}).
     * Bản sao được so TRONG BỘ NHỚ với document và bản nháp theo seq: câu server chưa có (mất cùng Redis, request lưu bị
     * 429/503 mà client chưa gửi lại) thì được bổ sung trong cùng lệnh đổi trạng thái; câu server đã có bản mới hơn hoặc
     * bằng thì bỏ qua. Bình thường không có câu nào thiếu: gửi cả danh sách không tốn thêm lệnh ghi nào. Bản sao được
     * kiểm tra hợp lệ TRƯỚC khi khóa bản nháp: sai thì 400, bài không bị khóa.
     *
     * <p>Quá hạn nộp + grace thì bản sao bị bỏ qua, bài vẫn được nộp với những câu server đã nhận trước giờ: giống hệt
     * khi {@link AutoSubmitter} nộp hộ.
     *
     * <p>Không đòi khảo sát còn OPEN: đóng tay đã rút hạn nộp của mọi bài về lúc đóng, nên trong grace người làm vẫn tự
     * nộp được kèm bản sao, quá grace thì chỉ nộp được những gì server đã nhận.
     */
    public Mono<SurveyResponse> submit(String surveyId, String userId, SubmitRequest request) {
        return survey(surveyId).flatMap(survey -> {
            List<AnswerUpdate> fromClient = clientCopy(survey, SurveyResponse.idOf(surveyId, userId), request);
            return submitAnswers(survey.questions(), surveyId, userId, fromClient);
        });
    }

    /**
     * Nộp hộ một bài đã quá hạn nộp + grace (người làm đóng tab, mất mạng). Không cần khảo sát còn mở, không có bản sao
     * của client. Nhiều instance cùng chạy job có thể cùng nộp một bài: điều kiện {@code IN_PROGRESS} khi đổi trạng
     * thái làm chỉ một bên thắng, bên kia nhận lại bài đã nộp.
     */
    public Mono<SurveyResponse> autoSubmit(SurveyResponse expired) {
        // Không cần danh sách câu bắt buộc: bài đã quá hạn thì không kiểm tra câu bắt buộc.
        return submitAnswers(List.of(), expired.surveyId(), expired.userId(), List.of());
    }

    /**
     * buffered: KHÓA bản nháp trước (từ đây mọi lần lưu câu bị 409), nộp, rồi XÓA bản nháp; lỗi thì mở khóa.
     *
     * <p>Khóa trước, xóa sau. Xóa ngay từ đầu thì một lần lưu đến giữa chừng sẽ không thấy bản nháp, dựng lại từ MongoDB
     * (vẫn IN_PROGRESS), được báo "lưu thành công", rồi consumer ghi câu đó thì bị chặn vì bài đã SUBMITTED: mất câu đã
     * báo lưu. Xóa sau khi nộp thì lần lưu đến muộn đọc MongoDB, thấy SUBMITTED, bị từ chối.
     */
    private Mono<SurveyResponse> submitAnswers(List<Question> questions, String surveyId, String userId,
                                               List<AnswerUpdate> fromClient) {
        if (!buffered) {
            return finish(questions, surveyId, userId, Mono.just(List.of()), fromClient, SUBMIT_ATTEMPTS);
        }
        String id = SurveyResponse.idOf(surveyId, userId);
        return lockDraft(id).flatMap(locked -> !locked
                // Không khóa được: đã nộp từ trước (trả lại kết quả cũ) hoặc chưa bắt đầu (404 như chế độ direct).
                ? findInMongo(surveyId, userId)
                : finish(questions, surveyId, userId, draft.answers(id), fromClient, SUBMIT_ATTEMPTS)
                        .onErrorResume(e -> draft.unfreeze(id).onErrorResume(x -> Mono.empty()).then(Mono.error(e)))
                        .flatMap(submitted -> draft.delete(id)
                                // Bài đã nộp xong; bản nháp còn sót (đang khóa) thì tự hết hạn theo hạn nộp.
                                .onErrorResume(e -> {
                                    log.warn("Không xóa được bản nháp {}: {}", id, e.toString());
                                    return Mono.empty();
                                })
                                .thenReturn(submitted)));
    }

    /** true: đã khóa bản nháp. false: bài đã nộp, hoặc chưa bắt đầu. Không có bản nháp thì dựng lại từ MongoDB. */
    private Mono<Boolean> lockDraft(String id) {
        return draft.freeze(id).flatMap(code -> code == 1
                ? Mono.just(true)
                : mongo.findById(id, SurveyResponse.class)
                        .filter(saved -> saved.status() == ResponseStatus.IN_PROGRESS)
                        .flatMap(saved -> draft.rehydrate(saved).then(draft.freeze(id)).map(again -> again == 1))
                        .defaultIfEmpty(false));
    }

    /**
     * Đọc document MỘT lần, so TRONG BỘ NHỚ với bản nháp và bản sao của client ({@link AnswerWrites#newerThan}), rồi
     * ghi phần chênh lệch VÀ đổi trạng thái trong MỘT lệnh ({@link AnswerWrites#submit}). Bình thường consumer đã ghi
     * đủ và bản sao trùng với server: chênh lệch rỗng, cả lần nộp chỉ tốn 1 lần đọc + 1 lần ghi MongoDB.
     *
     * <ul>
     *   <li>Bản nháp: đã được Redis nhận trước giờ, nên không xét hạn nộp. Đọc bản nháp là bắt buộc: khi job nộp hộ thì
     *       không có bản sao, và câu còn trong hàng đợi chỉ có ở bản nháp.</li>
     *   <li>Bản sao của client: chỉ nhận khi chưa quá hạn nộp + grace.</li>
     *   <li>Còn trong giờ thì phải đủ câu bắt buộc; đã hết giờ thì nộp những gì đang có.</li>
     * </ul>
     * Lệnh ghi không khớp (document đổi giữa lúc đọc và lúc ghi: consumer vừa ghi chính câu đó, một request nộp khác
     * thắng) thì đọc lại và tính lại, tối đa {@link #SUBMIT_ATTEMPTS} lần.
     */
    private Mono<SurveyResponse> finish(List<Question> questions, String surveyId, String userId,
                                        Mono<List<AnswerUpdate>> drafts, List<AnswerUpdate> fromClient,
                                        int attemptsLeft) {
        return Mono.zip(findInMongo(surveyId, userId), drafts).flatMap(read -> {
            SurveyResponse current = read.getT1();
            if (current.status() == ResponseStatus.SUBMITTED) {
                return Mono.just(current);   // đã nộp từ trước: trả lại kết quả cũ
            }
            Instant now = Instant.now();
            List<AnswerUpdate> candidates = new ArrayList<>(read.getT2());
            if (current.deadline() != null && current.deadline().isAfter(now.minus(grace))) {
                candidates.addAll(fromClient);
            }
            List<AnswerUpdate> missing = AnswerWrites.newerThan(current, candidates);

            boolean timeUp = current.deadline() != null && !now.isBefore(current.deadline());
            if (!timeUp) {
                Set<String> answered = new HashSet<>(current.answersOrEmpty().keySet());
                missing.forEach(update -> answered.add(update.questionId()));
                List<String> unanswered = questions.stream()
                        .filter(Question::required)
                        .map(Question::id)
                        .filter(qid -> !answered.contains(qid))
                        .toList();
                if (!unanswered.isEmpty()) {
                    return Mono.error(new ResponseStatusException(HttpStatus.BAD_REQUEST,
                            "Chưa trả lời câu bắt buộc: " + unanswered));
                }
            }
            return writes.submit(current.id(), missing, now)
                    .switchIfEmpty(Mono.defer(() -> attemptsLeft > 1
                            ? finish(questions, surveyId, userId, drafts, fromClient, attemptsLeft - 1)
                            : Mono.error(new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE,
                                    "Bài làm đang thay đổi, hãy nộp lại"))));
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

    // ------------------------------------------------------------------ hỗ trợ

    /** Đường hiếm: câu update khớp 0 document. Đọc lại để biết vì sao. */
    private Mono<SaveResult> explainNotSaved(String id, String questionId, Instant cutoff) {
        return mongo.findById(id, SurveyResponse.class)
                .switchIfEmpty(Mono.error(ResponseService::notStarted))
                .flatMap(response -> {
                    if (response.status() == ResponseStatus.SUBMITTED) {
                        return Mono.error(alreadySubmitted());
                    }
                    if (response.deadline() == null || !response.deadline().isAfter(cutoff)) {
                        return Mono.error(expired());
                    }
                    SurveyResponse.Answer current = response.answersOrEmpty().get(questionId);
                    // Còn lại: request cũ đến muộn. Không phải lỗi: bỏ qua và cho client biết seq hiện tại.
                    return Mono.just(new SaveResult(false, current == null ? 0 : current.seq()));
                });
    }

    /**
     * Khảo sát còn nhận câu trả lời cho bài ĐANG làm: đã mở và chưa bị đóng tay. Không xét hạn chót của đợt thi ở đây:
     * hạn nộp của từng bài (không bao giờ quá hạn chót) đã được kiểm tra khi ghi, kèm grace.
     */
    private Mono<Survey> openSurvey(String surveyId) {
        return survey(surveyId).flatMap(survey -> survey.isOpen()
                ? Mono.just(survey)
                : Mono.error(new ResponseStatusException(HttpStatus.CONFLICT, "Khảo sát không mở")));
    }

    /** Khảo sát nhận người bắt đầu làm: đã mở và chưa tới hạn chót của đợt thi. */
    private Mono<Survey> startableSurvey(String surveyId, Instant now) {
        return survey(surveyId).flatMap(survey -> survey.isOpenAt(now)
                ? Mono.just(survey)
                : Mono.error(new ResponseStatusException(HttpStatus.CONFLICT,
                        survey.isOpen() ? "Đợt thi đã kết thúc" : "Khảo sát không mở")));
    }

    private Mono<Survey> survey(String surveyId) {
        return surveys.get(surveyId)
                .switchIfEmpty(Mono.error(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Không có khảo sát " + surveyId)));
    }

    private static Query byId(String id) {
        return new Query(where("_id").is(id));
    }
}
