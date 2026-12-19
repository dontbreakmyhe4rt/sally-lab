package com.sallylab.survey;

import jakarta.validation.Valid;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;

import java.util.List;

/** Thân request tạo hoặc sửa khảo sát (API quản trị). timeLimitSeconds: thời gian làm bài, 10 giây tới 1 ngày. */
public record SurveyRequest(
        @NotBlank @Size(max = 200) String title,
        @NotEmpty @Size(max = 200) List<@Valid QuestionRequest> questions,
        @NotNull @Min(10) @Max(86_400) Integer timeLimitSeconds) {

    /** Mã câu hỏi được dùng làm tên trường MongoDB: cấm '.', '$' và ký tự lạ. */
    public static final String ID_PATTERN = "[A-Za-z0-9_-]{1,32}";

    public record QuestionRequest(
            @NotBlank @Pattern(regexp = ID_PATTERN) String id,
            @NotNull QuestionType type,
            @NotBlank @Size(max = 1000) String text,
            boolean required,
            @Size(max = 50) List<@NotBlank @Size(max = 200) String> options) {
    }
}
