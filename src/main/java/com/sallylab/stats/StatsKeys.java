package com.sallylab.stats;

import com.sallylab.survey.Question;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;

/** Tên key Redis và tên trường bộ đếm, dùng chung cho StatsCounter, StatsFlusher, StatsService. */
final class StatsKeys {

    static final String VIEWS = "views";
    static final String STARTED = "started";
    static final String ANSWER_SAVES = "answerSaves";
    static final String SUBMITTED = "submitted";
    /** Các trường đếm thường (khác trường phân bố lựa chọn). Cùng tên với trường của {@link SurveyStats}. */
    static final Set<String> SIMPLE_FIELDS = Set.of(VIEWS, STARTED, ANSWER_SAVES, SUBMITTED);

    static final String OPTION_PREFIX = "opt:";
    static final String DIRTY = "stats:dirty";

    private StatsKeys() {
    }

    static String counters(String surveyId) {
        return "stats:" + surveyId;
    }

    static String uniqueViewers(String surveyId) {
        return "uv:" + surveyId;
    }

    /** Trường Redis cho phân bố: {@code opt:{qid}:{choice}}. Trong MongoDB lưu thành {@code options."{qid}:{choice}"}. */
    static String option(String questionId, String choice) {
        return OPTION_PREFIX + questionId + ":" + choice;
    }

    /**
     * Những gì được đếm trong phân bố kết quả: CHỈ SỐ lựa chọn (chọn một, chọn nhiều) hoặc điểm (chấm điểm).
     * Dùng chỉ số chứ không dùng chữ, vì chữ có thể chứa '.' hay '$' (không hợp lệ trong tên trường MongoDB).
     */
    static List<String> countableKeys(Question question, Object value) {
        switch (question.type()) {
            case SINGLE_CHOICE: {
                int index = question.options().indexOf(String.valueOf(value));
                return index < 0 ? List.of() : List.of(String.valueOf(index));
            }
            case MULTI_CHOICE: {
                List<String> keys = new ArrayList<>();
                if (value instanceof List<?> items) {
                    for (Object item : items) {
                        int index = question.options().indexOf(String.valueOf(item));
                        if (index >= 0) {
                            keys.add(String.valueOf(index));
                        }
                    }
                }
                return keys;
            }
            case RATING:
                return List.of(String.valueOf(value));
            default:
                return List.of();
        }
    }
}
