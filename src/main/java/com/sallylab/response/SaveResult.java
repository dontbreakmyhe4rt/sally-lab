package com.sallylab.response;

/**
 * @param saved      true: đã lưu. false: bị bỏ qua vì server đã có câu trả lời mới hơn (seq lớn hơn hoặc bằng).
 * @param currentSeq seq đang lưu trên server (client dùng để đồng bộ lại nếu cần)
 */
public record SaveResult(boolean saved, long currentSeq) {
}
