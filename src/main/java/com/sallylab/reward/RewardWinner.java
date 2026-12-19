package com.sallylab.reward;

import org.springframework.data.annotation.Id;
import org.springframework.data.mongodb.core.index.Indexed;
import org.springframework.data.mongodb.core.mapping.Document;

import java.time.Instant;

/**
 * Người đã nhận quà: nguồn sự thật cuối cùng. {@code _id = surveyId:userId} là khóa duy nhất, nên dù Redis có sai
 * (mất dữ liệu, dựng lại), một người cũng không thể có hai bản ghi trúng quà.
 */
@Document("reward_winners")
public record RewardWinner(@Id String id, @Indexed String surveyId, String userId, Instant wonAt) {

    public static String idOf(String surveyId, String userId) {
        return surveyId + ":" + userId;
    }
}
