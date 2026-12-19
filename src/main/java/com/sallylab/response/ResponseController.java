package com.sallylab.response;

import com.sallylab.survey.SurveyRequest;
import com.sallylab.web.UserIds;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;
import reactor.core.publisher.Mono;

import java.util.regex.Pattern;

/**
 * Bài làm của người dùng hiện tại (nhận diện bằng header {@code X-User-Id}; lab không làm xác thực).
 *
 * <pre>
 *  POST /surveys/{id}/responses                     bắt đầu làm / mở lại bài dở
 *  PUT  /surveys/{id}/responses/answers/{qid}       lưu MỘT câu, gọi mỗi khi người dùng chọn hoặc gõ xong
 *  POST /surveys/{id}/responses/submit              nộp bài; body (không bắt buộc) là bản sao câu trả lời client giữ
 *  GET  /surveys/{id}/responses                     xem bài của mình
 * </pre>
 */
@RestController
public class ResponseController {

    private static final Pattern QUESTION_ID = Pattern.compile(SurveyRequest.ID_PATTERN);

    private final ResponseService responses;

    public ResponseController(ResponseService responses) {
        this.responses = responses;
    }

    @PostMapping("/surveys/{surveyId}/responses")
    public Mono<SurveyResponse> start(@PathVariable String surveyId, @RequestHeader("X-User-Id") String userId) {
        return Mono.defer(() -> responses.start(surveyId, checkUser(userId)));
    }

    @GetMapping("/surveys/{surveyId}/responses")
    public Mono<SurveyResponse> mine(@PathVariable String surveyId, @RequestHeader("X-User-Id") String userId) {
        return Mono.defer(() -> responses.find(surveyId, checkUser(userId)));
    }

    @PutMapping("/surveys/{surveyId}/responses/answers/{questionId}")
    public Mono<SaveResult> saveAnswer(@PathVariable String surveyId, @PathVariable String questionId,
                                       @RequestHeader("X-User-Id") String userId,
                                       @Valid @RequestBody SaveAnswerRequest request) {
        return Mono.defer(() -> {
            if (!QUESTION_ID.matcher(questionId).matches()) {
                throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Mã câu hỏi không hợp lệ");
            }
            return responses.saveAnswer(surveyId, checkUser(userId), questionId, request);
        });
    }

    @PostMapping("/surveys/{surveyId}/responses/submit")
    public Mono<SurveyResponse> submit(@PathVariable String surveyId, @RequestHeader("X-User-Id") String userId,
                                       @RequestBody(required = false) SubmitRequest request) {
        return Mono.defer(() -> responses.submit(surveyId, checkUser(userId), request));
    }

    private static String checkUser(String userId) {
        return UserIds.check(userId);
    }
}
