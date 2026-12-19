package com.sallylab.response;

import com.fasterxml.jackson.databind.JsonNode;
import com.sallylab.survey.Question;
import org.springframework.http.HttpStatus;
import org.springframework.web.server.ResponseStatusException;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.Set;

/**
 * Kiểm tra câu trả lời theo định nghĩa câu hỏi (lấy từ cache, không đọc DB) và chuyển về kiểu Java để lưu MongoDB.
 * Kiểm tra ở server là bắt buộc dù client đã kiểm tra: không tin dữ liệu từ client.
 */
final class AnswerValidator {

    static final int MAX_TEXT_LENGTH = 2000;
    static final int MIN_RATING = 1;
    static final int MAX_RATING = 5;

    private AnswerValidator() {
    }

    /** @return String, List&lt;String&gt; hoặc Integer tùy loại câu hỏi */
    static Object normalize(Question question, JsonNode value) {
        switch (question.type()) {
            case SINGLE_CHOICE:
                if (!value.isTextual() || !question.options().contains(value.asText())) {
                    throw invalid(question, "phải là một trong các lựa chọn " + question.options());
                }
                return value.asText();
            case MULTI_CHOICE:
                if (!value.isArray() || value.isEmpty()) {
                    throw invalid(question, "phải là mảng khác rỗng");
                }
                Set<String> picked = new LinkedHashSet<>();
                for (JsonNode item : value) {
                    if (!item.isTextual() || !question.options().contains(item.asText())) {
                        throw invalid(question, "mỗi phần tử phải là một trong các lựa chọn " + question.options());
                    }
                    picked.add(item.asText());
                }
                return new ArrayList<>(picked);
            case TEXT:
                if (!value.isTextual() || value.asText().length() > MAX_TEXT_LENGTH) {
                    throw invalid(question, "phải là chuỗi tối đa " + MAX_TEXT_LENGTH + " ký tự");
                }
                return value.asText();
            case RATING:
                if (!value.isInt() || value.asInt() < MIN_RATING || value.asInt() > MAX_RATING) {
                    throw invalid(question, "phải là số nguyên từ " + MIN_RATING + " đến " + MAX_RATING);
                }
                return value.asInt();
            default:
                throw invalid(question, "loại câu hỏi không hỗ trợ");
        }
    }

    private static ResponseStatusException invalid(Question question, String reason) {
        return new ResponseStatusException(HttpStatus.BAD_REQUEST, "Câu " + question.id() + ": " + reason);
    }
}
