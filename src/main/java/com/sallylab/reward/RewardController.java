package com.sallylab.reward;

import com.sallylab.web.UserIds;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Mono;

/**
 * <pre>
 *  POST /surveys/{id}/reward     nhận quà (đã nộp bài). Trả về WON, ALREADY_WON hoặc SOLD_OUT.
 *  GET  /surveys/{id}/reward     số suất còn lại, và người dùng đã nhận chưa
 * </pre>
 */
@RestController
public class RewardController {

    private final RewardService rewards;

    public RewardController(RewardService rewards) {
        this.rewards = rewards;
    }

    @PostMapping("/surveys/{surveyId}/reward")
    public Mono<RewardResult> claim(@PathVariable String surveyId, @RequestHeader(UserIds.HEADER) String userId) {
        return Mono.defer(() -> rewards.claim(surveyId, UserIds.check(userId)));
    }

    @GetMapping("/surveys/{surveyId}/reward")
    public Mono<RewardView> view(@PathVariable String surveyId, @RequestHeader(UserIds.HEADER) String userId) {
        return Mono.defer(() -> rewards.view(surveyId, UserIds.check(userId)));
    }
}
