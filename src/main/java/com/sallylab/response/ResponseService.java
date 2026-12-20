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
 * điều kiện nằm trong câu update nên không có khoảng hở giữa "kiểm tra" và "ghi".
 *
 * <p>Định nghĩa khảo sát luôn lấy từ {@link SurveyCache}: mỗi lần lưu một câu đều cần biết câu hỏi và lựa chọn hợp lệ,
 * nên luồng ghi cũng là luồng đọc. Không có cache thì mỗi lần autosave thành 2 thao tác DB.
 *
 * <h2>Hai chế độ lưu câu trả lời ({@code sally.autosave.mode})</h2>
 * <ul>
 *   <li><b>direct:</b> mỗi lần lưu là một câu update có điều kiện trên MongoDB; trả lời chính xác ngay (đã lưu, request
 *       cũ, đã nộp, hết giờ).</li>
 *   <li><b>buffered:</b> kiểm tra dữ liệu, đẩy vào Redis Stream ({@link AnswerQueue}, một lệnh XADD), trả lời "đã nhận"
 *       ngay; {@link AnswerStreamConsumer} gom thành bulkWrite với CÙNG các điều kiện. Request lạc (cũ hơn, sau khi
 *       nộp, sau giờ) vẫn nhận 200 nhưng bị bỏ khi ghi. Không có bản nháp: đọc bài làm là đọc MongoDB; nộp bài thì chờ
 *       hàng đợi ghi xong các câu nhận trước lúc nộp rồi mới đọc.</li>
 * </ul>
 * Hành vi chung của hai chế độ nằm trong ResponseFlowTest (DirectResponseFlowTest chạy lại ở chế độ direct, kèm các test
 * về phản hồi tức thì); hành vi riêng của hàng đợi nằm trong BufferedAutosaveTest.
 *
 * <h2>Bài thi có giới hạn thời gian</h2>
 * Mỗi bài làm có {@code deadline} riêng, tính theo giờ SERVER lúc bắt đầu. Câu nhận sau {@code deadline + grace} không
 * được ghi, bản sao của client lúc nộp không được tính, nộp bài không cần đủ câu bắt buộc (hết giờ là phải nộp).
 * Người bỏ dở thì {@link AutoSubmitter} nộp hộ. Grace dành cho request gửi trước giờ nhưng đến muộn vì mạng.
 */
@Service
public class ResponseService {

    private static final Logger log = LoggerFactory.getLogger(ResponseService.class);

    /** Số lần đọc lại và thử ghi khi nộp bài mà document đổi giữa chừng (hiếm). */
    private static final int SUBMIT_ATTEMPTS = 3;

    private final ReactiveMongoTemplate mongo;
    private final SurveyCache surveys;
    private final AnswerWrites writes;
    private final AnswerQueue queue;
    private final boolean buffered;
    private final Duration grace;

    public ResponseService(ReactiveMongoTemplate mongo, SurveyCache surveys, AnswerWrites writes, AnswerQueue queue,
                           AutosaveProperties props, ExamProperties exam) {
        this.mongo = mongo;
        this.surveys = surveys;
        this.writes = writes;
        this.queue = queue;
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
                    .then(mongo.findById(id, SurveyResponse.class));
        });
    }

    /**
     * Bài làm hiện tại, đọc từ MongoDB. buffered: câu vừa lưu vài chục mili giây trước có thể chưa có; client giữ sẵn
     * mọi câu trả lời của nó (để gửi lúc nộp) nên tự gộp phần của mình. Tải lại trang hiếm nên không đáng giữ bản nháp.
     */
    public Mono<SurveyResponse> find(String surveyId, String userId) {
        return findInMongo(surveyId, userId);
    }

    private Mono<SurveyResponse> findInMongo(String surveyId, String userId) {
        return mongo.findById(SurveyResponse.idOf(surveyId, userId), SurveyResponse.class)
                .switchIfEmpty(Mono.error(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Chưa bắt đầu làm khảo sát")));
    }

    /**
     * Lưu MỘT câu trả lời. Kiểm tra dữ liệu theo định nghĩa câu hỏi (sai thì 400), rồi:
     * <ul>
     *   <li>direct: một câu {@code $set answers.<qid>} có điều kiện (xem {@link AnswerWrites}): bài còn IN_PROGRESS,
     *       câu nhận trước hạn nộp + grace, seq mới hơn. Chỉ ghi đúng trường của câu đó.</li>
     *   <li>buffered: một lệnh XADD, trả {@code saved=true} nghĩa là "đã nhận"; các điều kiện trên được áp khi consumer
     *       ghi.</li>
     * </ul>
     * {@code at} là giờ server lúc nhận request: hạn nộp so với mốc này, nên consumer ghi muộn cũng không sai.
     */
    public Mono<SaveResult> saveAnswer(String surveyId, String userId, String questionId, SaveAnswerRequest request) {
        return openSurvey(surveyId).flatMap(survey -> {
            Question question = survey.question(questionId).orElseThrow(() ->
                    new ResponseStatusException(HttpStatus.NOT_FOUND, "Không có câu hỏi " + questionId));
            Object value = AnswerValidator.normalize(question, request.value());

            AnswerUpdate update = new AnswerUpdate(SurveyResponse.idOf(surveyId, userId), questionId, value,
                    request.seq(), Instant.now());
            return buffered ? enqueue(update) : saveToMongo(update);
        });
    }

    private Mono<SaveResult> saveToMongo(AnswerUpdate update) {
        return writes.applyOne(update).flatMap(saved -> saved
                ? Mono.just(new SaveResult(true, update.seq()))
                : explainNotSaved(update.responseId(), update.questionId(), update.at().minus(grace)));
    }

    /**
     * Đẩy vào hàng đợi. <b>Redis lỗi thì ghi thẳng MongoDB</b> (như chế độ direct): chậm hơn nhưng người dùng vẫn lưu
     * được bài. An toàn vì điều kiện seq nằm trong câu update: khi Redis trở lại, bản ghi cũ còn trong stream có seq nhỏ
     * hơn không đè được câu đã ghi thẳng.
     */
    private Mono<SaveResult> enqueue(AnswerUpdate update) {
        return queue.enqueue(update)
                .thenReturn(new SaveResult(true, update.seq()))
                .onErrorResume(e -> {
                    log.warn("Không đẩy được vào hàng đợi trên Redis, ghi thẳng MongoDB: {}", e.toString());
                    return saveToMongo(update);
                });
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
     * <p><b>Đối chiếu đầu-cuối:</b> client gửi kèm bản sao câu trả lời nó đang giữ ({@link SubmitRequest}). Bản sao được
     * so TRONG BỘ NHỚ với document theo seq: câu server chưa có (mất cùng Redis, request lưu bị 429/503 mà client chưa
     * gửi lại) thì được bổ sung trong cùng lệnh đổi trạng thái; câu server đã có bản mới hơn hoặc bằng thì bỏ qua. Bình
     * thường không có câu nào thiếu: gửi cả danh sách không tốn thêm lệnh ghi nào. Bản sao sai thì 400.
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
            Mono<SurveyResponse> finish = finish(survey.questions(), surveyId, userId, fromClient, SUBMIT_ATTEMPTS);
            // buffered: chờ hàng đợi ghi xong mọi câu nhận TRƯỚC lúc nộp. Bình thường đúng ngay lần hỏi đầu. Cần cả khi có
            // bản sao: bản sao từ một tab cũ có thể thiếu câu mới hơn đang nằm trong hàng đợi.
            // Redis lỗi thì không biết hàng đợi tới đâu: vẫn nộp, dựa vào bản sao của client (lúc đó autosave cũng đang
            // ghi thẳng MongoDB). Hết thời gian chờ (503) thì trả lỗi để client thử lại.
            return buffered
                    ? queue.awaitWrittenUpTo(Instant.now())
                            .onErrorResume(e -> !(e instanceof ResponseStatusException), e -> {
                                log.warn("Không kiểm tra được hàng đợi trên Redis, nộp luôn: {}", e.toString());
                                return Mono.empty();
                            })
                            .then(finish)
                    : finish;
        });
    }

    /**
     * Nộp hộ một bài đã quá hạn nộp + grace (người làm đóng tab, mất mạng). Không cần khảo sát còn mở, không có bản sao
     * của client. Nhiều instance cùng chạy job có thể cùng nộp một bài: điều kiện {@code IN_PROGRESS} khi đổi trạng
     * thái làm chỉ một bên thắng, bên kia nhận lại bài đã nộp.
     *
     * <p>buffered: chỉ nộp khi hàng đợi đã ghi xong mọi câu nhận tới {@code deadline + grace} (câu nhận sau mốc đó đằng
     * nào cũng bị bỏ). Chưa xong (consumer bị dồn việc) thì bỏ qua, lượt sau của job thử lại: không chờ trong job.
     *
     * @return bài đã nộp; rỗng nếu lượt này bỏ qua
     */
    public Mono<SurveyResponse> autoSubmit(SurveyResponse expired) {
        // Không cần danh sách câu bắt buộc: bài đã quá hạn thì không kiểm tra câu bắt buộc.
        Mono<SurveyResponse> finish = finish(List.of(), expired.surveyId(), expired.userId(), List.of(), SUBMIT_ATTEMPTS);
        if (!buffered || expired.deadline() == null) {
            return finish;
        }
        return queue.writtenUpTo(expired.deadline().plus(grace))
                .flatMap(written -> written ? finish : Mono.<SurveyResponse>empty());
    }

    /**
     * Đọc document MỘT lần, so TRONG BỘ NHỚ với bản sao của client ({@link AnswerWrites#newerThan}), rồi ghi phần chênh
     * lệch VÀ đổi trạng thái trong MỘT lệnh ({@link AnswerWrites#submit}). Bình thường chênh lệch rỗng: cả lần nộp chỉ
     * tốn 1 lần đọc + 1 lần ghi MongoDB.
     *
     * <ul>
     *   <li>Bản sao của client: chỉ tính khi chưa quá hạn nộp + grace.</li>
     *   <li>Còn trong giờ thì phải đủ câu bắt buộc; đã hết giờ thì nộp những gì đang có.</li>
     * </ul>
     * Lệnh ghi không khớp (document đổi giữa lúc đọc và lúc ghi: consumer vừa ghi chính câu đó, một request nộp khác
     * thắng) thì đọc lại và tính lại, tối đa {@link #SUBMIT_ATTEMPTS} lần.
     */
    private Mono<SurveyResponse> finish(List<Question> questions, String surveyId, String userId,
                                        List<AnswerUpdate> fromClient, int attemptsLeft) {
        return findInMongo(surveyId, userId).flatMap(current -> {
            if (current.status() == ResponseStatus.SUBMITTED) {
                return Mono.just(current);   // đã nộp từ trước: trả lại kết quả cũ
            }
            Instant now = Instant.now();
            boolean copyInTime = current.deadline() != null && current.deadline().isAfter(now.minus(grace));
            List<AnswerUpdate> missing = AnswerWrites.newerThan(current, copyInTime ? fromClient : List.of());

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
                            ? finish(questions, surveyId, userId, fromClient, attemptsLeft - 1)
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

    /** Đường hiếm (chế độ direct): câu update khớp 0 document. Đọc lại để biết vì sao. */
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
