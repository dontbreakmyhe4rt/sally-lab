package com.sallylab.web;

import org.springframework.http.HttpStatus;
import org.springframework.web.server.ResponseStatusException;

import java.util.regex.Pattern;

/** Kiểm tra header {@code X-User-Id} (lab không làm xác thực, người dùng tự khai mã của mình). */
public final class UserIds {

    public static final String HEADER = "X-User-Id";

    /** userId nằm trong _id của document ("surveyId:userId") và trong key Redis nên chỉ cho ký tự an toàn, không có ':'. */
    private static final Pattern USER_ID = Pattern.compile("[A-Za-z0-9_.@-]{1,64}");

    private UserIds() {
    }

    public static boolean isValid(String userId) {
        return userId != null && USER_ID.matcher(userId).matches();
    }

    public static String check(String userId) {
        if (!isValid(userId)) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "X-User-Id không hợp lệ");
        }
        return userId;
    }
}
