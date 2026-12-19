package com.sallylab.reward;

public enum RewardStatus {
    /** Vừa nhận được một suất. */
    WON,
    /** Đã nhận từ trước (bấm lại, mạng gửi lại): không tốn thêm suất. */
    ALREADY_WON,
    /** Hết suất. */
    SOLD_OUT
}
