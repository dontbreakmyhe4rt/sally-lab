package com.sallylab.survey;

import java.util.List;

/**
 * @param id      mã câu hỏi, dùng làm TÊN TRƯỜNG trong MongoDB ({@code answers.<id>}), nên chỉ cho phép
 *                chữ, số, '_' và '-' (xem {@link SurveyRequest#ID_PATTERN}). Cho phép '.' hay '$' là để người dùng
 *                chèn đường dẫn tùy ý vào câu update.
 * @param options các lựa chọn (SINGLE_CHOICE, MULTI_CHOICE); rỗng với TEXT và RATING
 */
public record Question(String id, QuestionType type, String text, boolean required, List<String> options) {
}
