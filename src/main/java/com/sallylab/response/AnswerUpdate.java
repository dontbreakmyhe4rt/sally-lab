package com.sallylab.response;

import java.time.Instant;

/**
 * Một lần lưu một câu trả lời, chờ được ghi vào MongoDB.
 *
 * @param responseId _id của bài làm ({@code surveyId:userId})
 * @param value      giá trị đã chuẩn hóa (String, List&lt;String&gt; hoặc Integer)
 */
record AnswerUpdate(String responseId, String questionId, Object value, long seq, Instant at) {
}
