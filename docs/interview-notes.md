# Câu hỏi phỏng vấn: SALLY (đọc nhiều, ghi nhiều)

Tự trả lời to trước, rồi mới đọc gợi ý. Con số trong lab là ví dụ; khi phỏng vấn, nói con số thật hoặc nói rõ là ước lượng.

---

## 1. Kể về hệ thống chịu tải cao anh từng làm

> "Nền tảng khảo sát trực tuyến. Tải có hai đặc điểm. Thứ nhất, **dồn theo đợt và đọc cùng một chỗ**: khi gửi thông báo
> đợt khảo sát, hàng chục nghìn người mở cùng một form trong vài phút. Thứ hai, **ghi rất nhiều**: frontend lưu ngay mỗi
> câu trả lời khi người dùng chọn, nên một người làm 20 câu là 20 lần ghi, cộng thêm bộ đếm lượt xem, lượt bắt đầu, lượt nộp.
>
> Tôi tách ba loại tải và giải từng loại:
> - đọc định nghĩa form: cache 2 tầng (trong JVM và Redis);
> - lưu câu trả lời: mỗi bài làm một document, lưu một câu là một update một trường, có điều kiện;
> - bộ đếm: đếm trên Redis vì mọi người cùng tăng một con số, rồi định kỳ chép sang MongoDB."

Ước lượng tải khi không có số đo (nói được phép tính là ghi điểm):
- 50.000 người nhận thông báo, 30% mở trong 10 phút đầu: 15.000 / 600 giây = **25 người/giây**, đỉnh phút đầu gấp 5–10 lần.
- Mỗi người: 1 lần mở form + 1 lần bắt đầu + 20 câu + 1 lần nộp ≈ **23 request**, trong đó **21 là ghi**.
- Đỉnh: 125–250 người/giây × 23 ≈ **3.000–6.000 request/giây**, phần lớn là ghi câu trả lời.

## 2. Vì sao cache 2 tầng, không chỉ Redis?

- Mọi người đọc **cùng một key**. Chỉ dùng Redis thì key đó nằm trên một node Redis: hot key, nghẽn mạng và CPU của node đó.
- Tầng 1 (Caffeine trong JVM) chặn phần lớn request trước khi ra mạng. TTL ngắn (5 giây) vì mỗi instance giữ bản riêng.
- Đánh đổi: các instance có thể lệch nhau tối đa 5 giây khi admin sửa form. Giảm bằng Pub/Sub báo xóa tầng 1.

## 3. Cache stampede xử lý thế nào?

- `AsyncCache.get(key, loader)` của Caffeine: trong một JVM, nhiều request cùng key chỉ tải **một lần**, các request khác
  chờ chung một future. Cả cụm còn tối đa N lần đọc DB (N = số instance).
- Nạp sẵn cache khi **mở** khảo sát, trước khi gửi thông báo.
- TTL ở Redis cộng độ lệch ngẫu nhiên để các key không hết hạn cùng lúc (avalanche).
- Chi tiết kỹ thuật hay bị hỏi: future được chia sẻ nên dùng `Mono.fromFuture(..., suppressCancel = true)`. Một client ngắt
  kết nối không được hủy future mà người khác đang chờ.

## 4. Autosave mỗi câu: sao không gom lại ghi theo lô?

Hai cách:

| | Ghi thẳng MongoDB (lab chọn) | Ghi Redis trước, đẩy MongoDB theo lô (write-behind) |
|---|---|---|
| Độ bền | Ghi xong là bền | Redis sập trước khi đẩy là mất câu trả lời |
| Tốc độ | Một update nhỏ, ~1–5ms | Nhanh hơn, DB chịu ít lần ghi hơn |
| Độ phức tạp | Thấp | Phải xử lý: thứ tự, đẩy lỗi, đọc lại bài dở từ hai nơi |
| Khi nào hợp | Ghi **phân tán** (mỗi người một document), DB chịu được | DB thực sự không chịu nổi |

Lý do chọn ghi thẳng: câu trả lời là **dữ liệu gốc**, mất là người dùng phải làm lại. Và ghi phân tán thì không có điểm
nóng: thêm shard là thêm sức ghi. Ngược lại, **bộ đếm** dồn vào một chỗ, mất vài lượt đếm chấp nhận được, nên mới đưa lên Redis.

Giảm số lần ghi từ phía client cũng quan trọng không kém: **debounce** ô tự luận (gõ xong 500ms–1s mới gửi), không gửi mỗi
phím bấm.

## 5. Request đến sai thứ tự thì sao?

Người dùng chọn A rồi đổi sang B, nhưng request B tới trước. Không xử lý thì A (cũ) đè B (mới).

- Client tăng `seq` cho từng câu mỗi lần đổi đáp án.
- Server chỉ ghi khi `seq` mới **lớn hơn** seq đang lưu, ngay trong điều kiện của câu update:
  `{_id, status: IN_PROGRESS, $or: [{answers.q1.seq: {$exists: false}}, {answers.q1.seq: {$lt: seq}}]}`.
- Khớp 0 document thì mới đọc lại để báo lý do (đường hiếm). Đường thường chỉ tốn một lần ghi.
- Vì sao không dùng thời gian của server: hai request đến gần như cùng lúc trên hai instance, đồng hồ có thể lệch. Thứ tự đúng
  là thứ tự người dùng thao tác, chỉ client biết.

## 6. Thiết kế dữ liệu MongoDB? Shard thế nào?

- `surveys`: một document cho cả form (câu hỏi nhúng bên trong), đọc một lần là đủ.
- `responses`: **một document cho một bài làm**, `_id = surveyId:userId`, mỗi câu là một trường trong `answers`.
  - Lưu một câu là `$set` một trường: nguyên tử trên một document, không cần transaction.
  - `_id` theo cặp (khảo sát, người) nên bấm "bắt đầu" bao nhiêu lần cũng chỉ một document.
  - Không nhét mọi câu trả lời của cả khảo sát vào một document (giới hạn 16MB, và thành điểm nóng).
- Shard `responses` theo **hashed `_id`**: ghi rải đều. Đừng shard theo `surveyId` thuần: đợt khảo sát hot dồn vào một shard.
- Index `{surveyId, status}` cho đếm và xuất kết quả.

## 7. Bộ đếm: vì sao Redis? Mất dữ liệu thì sao?

- Hàng chục nghìn lần `$inc` vào **một** document MongoDB thì xếp hàng trên document đó. Redis `HINCRBY` trong RAM, vài micro giây.
- Người xem duy nhất: HyperLogLog (`PFADD`/`PFCOUNT`), ~12KB mỗi khảo sát dù có hàng triệu người, sai số ~0,81%.
  Cần chính xác tuyệt đối thì dùng SET (tốn bộ nhớ theo số người) hoặc đếm từ dữ liệu gốc.
- Chép sang MongoDB bằng **`$max` của tổng**, không phải `$inc` của phần tăng thêm:
  - chép lại bao nhiêu lần cũng đúng (idempotent);
  - Redis mất dữ liệu đếm lại từ 0 thì MongoDB vẫn giữ số lớn hơn.
- Đọc lấy số lớn hơn giữa Redis và MongoDB.
- Bộ đếm là **dữ liệu dẫn xuất**: started/submitted tính lại được từ `responses` (`/stats/rebuild`).
- Bật AOF cho Redis (`appendfsync everysec`): khởi động lại mất tối đa khoảng 1 giây dữ liệu.
- Nếu một key Redis cũng quá nóng (hàng trăm nghìn lần/giây): chia bộ đếm thành N key con rồi cộng khi đọc, hoặc cộng dồn
  trong JVM (`LongAdder`) rồi đẩy lên Redis mỗi giây.

## 8. Xuất Excel kết quả (phần ngoài lab)

- Tác vụ **nặng**, không phải TPS cao, nhưng chạy chung service sẽ phá luồng TPS cao: chiếm event loop của WebFlux,
  tốn heap, GC dừng lâu, request treo tới timeout 504.
- Thiết kế: API nhận yêu cầu, lưu job, trả `202` + jobId ngay → service riêng đọc `responses` bằng cursor (index
  `{surveyId, status}`), ghi Excel streaming (`SXSSFWorkbook`, giữ ~100 dòng trong RAM) → đẩy file lên S3 → báo người dùng.
- Giới hạn số job đồng thời; cùng yêu cầu đang chạy thì trả lại job cũ.

## 9. Vì sao WebFlux? Có cần không khi đã có virtual thread?

- Phần lớn thời gian của mỗi request là chờ I/O (MongoDB, Redis). Non-blocking: vài thread phục vụ hàng nghìn kết nối.
- Quy tắc sống còn: **không có lời gọi blocking trong chuỗi reactive** (lab dùng driver reactive cho cả MongoDB và Redis).
- Java 21 virtual thread làm giảm lý do dùng WebFlux cho bài toán chờ I/O. WebFlux vẫn mạnh khi cần streaming và backpressure.

## 10. Redis sập thì hệ thống ra sao?

| Chức năng | Hành vi |
|---|---|
| Đọc form | Tầng 1 vẫn phục vụ; hết tầng 1 thì đọc MongoDB (chậm hơn, nhưng gộp tải nên không dồn) |
| Lưu câu trả lời | Không ảnh hưởng: ghi thẳng MongoDB |
| Bộ đếm | Mất các lượt đếm trong lúc sập (timeout 300ms, lỗi chỉ log); đọc số liệu dùng ảnh chụp MongoDB |

Nguyên tắc: **đếm là việc phụ, không được làm hỏng việc chính**.

## 11. Đo và chứng minh thế nào?

- Bắn tải bằng k6 (`load/survey-burst.js`): tăng vọt số người mở form trong 30 giây, giữ 1 phút.
- Xem p95/p99 theo từng API, tỷ lệ lỗi, số thao tác MongoDB mỗi giây, cache hit ratio, CPU của Redis.
- So sánh có cache và không có cache (đặt TTL rất nhỏ): p99 của `GET /surveys/{id}` và số lần đọc MongoDB.

---

## Câu chốt 30 giây

> "Tôi không coi tải cao là một bài toán chung. Tôi tách theo hình dạng của tải: đọc dồn vào một chỗ thì cache 2 tầng và
> gộp tải; ghi phân tán thì để mỗi người ghi document của mình, mỗi lần một trường, có điều kiện; ghi dồn vào một chỗ như
> bộ đếm thì đưa lên Redis rồi chép định kỳ. Mỗi chỗ tôi đều chọn rõ cái gì được phép mất: câu trả lời thì không, vài lượt
> đếm thì được."
