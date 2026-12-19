package com.sallylab.survey;

public enum QuestionType {
    /** Chọn một: giá trị là chuỗi, phải nằm trong options. */
    SINGLE_CHOICE,
    /** Chọn nhiều: giá trị là mảng chuỗi, mỗi phần tử nằm trong options. */
    MULTI_CHOICE,
    /** Tự luận: chuỗi, tối đa 2000 ký tự. */
    TEXT,
    /** Chấm điểm: số nguyên 1..5. */
    RATING
}
