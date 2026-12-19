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

## 4. Autosave mỗi câu: ghi thẳng hay gom lại ghi theo lô?

Lab có cả hai, chọn bằng `sally.autosave.mode`, và một bộ test hành vi chạy cho cả hai chế độ.

| | `direct`: ghi thẳng MongoDB | `buffered`: Redis Stream rồi `bulkWrite` (mặc định) |
|---|---|---|
| Mỗi lần lưu | Một update có điều kiện, ~1–5ms | Một script Lua trên Redis, dưới 1ms |
| Số lần ghi MongoDB | Bằng số lần lưu | 500 câu/lô thành một `bulkWrite`; đổi ý nhiều lần trong lô chỉ còn một lệnh |
| Độ bền | Ghi xong là bền | Phụ thuộc Redis (AOF `everysec`: mất tối đa ~1 giây khi Redis sập) |
| Đọc lại bài | Đọc MongoDB | MongoDB gộp với bản nháp trên Redis |
| Độ phức tạp | Thấp | Consumer group, nhận lại bản ghi, dead-letter, nộp bài phải đẩy hết hàng đợi |

Câu trả lời mẫu:

> "Ban đầu ghi thẳng MongoDB, vì mỗi người ghi document của mình nên không có điểm nóng. Khi số lần lưu lên vài nghìn
> mỗi giây, nút cổ chai là số lượt ghi: mỗi lần lưu là một lượt qua mạng và một lần ghi nhật ký. Tôi chuyển sang ghi
> Redis Stream rồi gom 500 câu thành một `bulkWrite`. Hai điều làm cách này an toàn: điều kiện `seq` làm mọi lần ghi
> idempotent và giao hoán được, nên dùng được bulkWrite không theo thứ tự và ghi lại không sai; và ghi xong mới XACK,
> nên consumer chết thì bản ghi được giao lại."

Giảm số lần ghi từ phía client cũng quan trọng: **debounce** ô tự luận (gõ xong 500ms–1s mới gửi).

### 4a. Gom ghi thì người dùng tải lại trang có thấy câu vừa chọn không?

Có. Script Lua ghi cùng lúc vào **bản nháp** (`draft:{surveyId:userId}`, một hash) và stream. Đọc bài làm = MongoDB gộp với
bản nháp, lấy câu có `seq` lớn hơn. Đây là read-your-writes khi ghi bất đồng bộ.

### 4b. Nộp bài khi câu trả lời còn nằm trong hàng đợi?

Ba bước, thứ tự là quan trọng:
1. **Khóa** bản nháp (`SUBMITTING`): từ đây mọi lần lưu bị từ chối ngay trên Redis.
2. **Đẩy hết** câu trong bản nháp xuống MongoDB, không chờ consumer.
3. Đổi trạng thái `IN_PROGRESS → SUBMITTED` trên MongoDB.

Bản ghi của bài này còn trong stream sẽ được consumer ghi sau, nhưng điều kiện `status = IN_PROGRESS` làm chúng khớp 0
document. Lỗi ở bước nào (thiếu câu bắt buộc, MongoDB lỗi) thì mở khóa.

### 4c. Consumer chết giữa chừng?

- Consumer group: mỗi bản ghi chỉ giao cho một consumer; bản ghi đã giao mà chưa XACK nằm trong danh sách chờ (PEL).
- Ghi MongoDB xong mới XACK. Chết trước khi XACK thì sau 30 giây consumer khác nhận lại (`XPENDING` + `XCLAIM`) và ghi
  lại. Ghi lại không sai vì có điều kiện `seq`.
- Giao quá 10 lần vẫn lỗi (bản ghi hỏng): chuyển sang stream `answers:dead`, XACK, để không chặn cả hàng đợi.
- Không dùng `XREADGROUP BLOCK`: Lettuce dùng chung một kết nối cho cả ứng dụng, lệnh BLOCK sẽ chặn các lệnh khác.

### 4d. Redis sập thì sao?

Lưu câu trả lời tự chuyển sang ghi thẳng MongoDB. An toàn vì điều kiện `seq` nằm trong câu update của MongoDB: Redis trở
lại, bản ghi cũ trong stream hay bản nháp cũ có seq nhỏ hơn đều không đè được câu đã ghi thẳng.

### 4e. Vậy gom ghi có đảm bảo không mất dữ liệu không?

Không tuyệt đối, và phải nói thẳng: server trả 200 khi câu mới nằm trên Redis. Nếu Redis mất dữ liệu trước khi consumer
ghi xuống MongoDB thì câu đó mất:
- Redis chết, AOF `everysec`: mất tối đa ~1 giây ghi.
- Master chết, chuyển sang replica (sao chép bất đồng bộ): mất phần replica chưa nhận.

Các trường hợp khác đều đã chặn: consumer chết (giao lại), ghi lặp (điều kiện seq), MongoDB sập lâu (dead-letter, và
nộp bài vẫn đẩy từ bản nháp), bị 429/503 (server không báo thành công).

**Cách bịt: đối chiếu đầu-cuối (end-to-end).** Trình duyệt luôn giữ đủ câu trả lời trên màn hình. Khi nộp, client gửi
kèm bản sao `{qid: {value, seq}}`. Server kiểm tra hợp lệ như autosave, rồi ghi chung một bulkWrite với bản nháp bằng
CÙNG điều kiện seq:
- Câu server chưa có: được bổ sung.
- Câu server có bản mới hơn hoặc bằng (tab cũ, client lạc hậu): giữ nguyên.
- Bản sao sai: 400 trước khi khóa bài, người dùng sửa tiếp được.

Vì sao không chỉ bật `appendfsync always` hay `WAIT`? `always` làm mỗi lần ghi chờ đĩa, mất phần lớn lợi ích của Redis;
`WAIT` chỉ giảm rủi ro khi chuyển sang replica, không loại bỏ được (Redis không đồng thuận như `w:majority`). Đối chiếu
đầu-cuối thì rẻ (thêm một body khi nộp) và đúng cả khi lỗi nằm ở chỗ không ngờ tới. Đây là lập luận "end-to-end
argument": đảm bảo cuối cùng phải đặt ở hai đầu, các tầng giữa chỉ để nhanh.

Còn một khe nhỏ: người dùng đóng trình duyệt **trước khi nộp** và Redis mất dữ liệu cùng lúc, thì lần sau mở lại thấy
câu đó trống và phải chọn lại. Với khảo sát là chấp nhận được. Dữ liệu tiền thì không dùng ghi đệm, ghi thẳng DB.

> "Ghi đệm đánh đổi cửa sổ ~1 giây trên Redis để lấy TPS. Tôi bịt bằng đối chiếu đầu-cuối: client gửi bản sao khi nộp,
> server bổ sung bằng cùng điều kiện seq, nên bài đã nộp không thiếu câu dù Redis mất gì."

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
| Lưu câu trả lời | Chế độ buffered tự chuyển sang ghi thẳng MongoDB (chậm hơn, vẫn đúng); nộp bài tạm lỗi |
| Nhận quà | Báo lỗi, người dùng bấm lại sau; không bao giờ phát thừa |
| Rate limit | Cho qua (fail-open); lớp load shedding vẫn bảo vệ instance |
| Bộ đếm | Mất các lượt đếm trong lúc sập (timeout 300ms, lỗi chỉ log); đọc số liệu dùng ảnh chụp MongoDB |

Nguyên tắc: **đếm là việc phụ, không được làm hỏng việc chính**.

## 11. Đo và chứng minh thế nào?

- Bắn tải bằng k6 (`load/survey-burst.js`): tăng vọt số người mở form trong 30 giây, giữ 1 phút.
- Xem p95/p99 theo từng API, tỷ lệ lỗi, số thao tác MongoDB mỗi giây, cache hit ratio, CPU của Redis.
- So sánh có cache và không có cache (đặt TTL rất nhỏ): p99 của `GET /surveys/{id}` và số lần đọc MongoDB.

## 12. "MongoDB nhanh vậy sao còn cần Redis?"

| MongoDB nhanh vì | MongoDB hết nhanh khi |
|---|---|
| Một document đủ dữ liệu, không join | Nhiều người cùng sửa **một** document (bộ đếm, số suất quà): xếp hàng |
| Ghi vào bộ nhớ, có nhật ký chống mất | Dữ liệu đang dùng vượt RAM: phải đọc đĩa |
| Index | Thiếu index (quét cả collection), thừa index (mỗi lần ghi cập nhật thêm) |
| | Mỗi replica set chỉ **một node nhận ghi**: sức ghi có trần, vượt thì phải sharding |

> "MongoDB nhanh khi dùng đúng cách. Tôi đặt Redis phía trước cho đúng những việc MongoDB làm kém: hàng chục nghìn người
> đọc cùng một document, hàng nghìn người cùng sửa một con số, và gom nhiều lần ghi nhỏ thành ít lần ghi lớn."

## 13. Flash sale: N suất, hàng nghìn người tranh

Lab: "100 người nộp bài và bấm nhận quà sớm nhất".

- **Vì sao không làm trên DB:** `findAndModify({remaining: {$gt: 0}}, {$inc: {remaining: -1}})` đúng, nhưng mọi request
  sửa CÙNG một document, xếp hàng lần lượt. Đó là hot key.
- **Redis + Lua:** một script làm trọn "đã nhận chưa → còn suất không → trừ suất → ghi tên", nguyên khối, vài micro giây.
  Không bao giờ phát quá số suất (không có khoảng hở giữa kiểm tra và trừ).
- **Cờ hết suất trong JVM:** sau khi hết suất, phần lớn traffic là người bấm muộn. Nhớ "hết" trong JVM 10 giây, trả lời
  ngay, không gọi Redis. Có TTL vì suất có thể được trả lại.
- **MongoDB là chốt cuối:** `reward_winners` có `_id = surveyId:userId`, khóa duy nhất chặn trùng kể cả khi Redis sai.
- **Ghi kép Redis → MongoDB:**
  - Ghi MongoDB lỗi: trả suất lại trên Redis (script `RELEASE` chỉ trả nếu người đó đang giữ suất, không trả hai lần).
  - Instance chết giữa hai bước: mất một suất. Chọn **phát thiếu chứ không phát thừa**, đối soát định kỳ để bù.
  - Redis mất dữ liệu: khởi tạo lại từ MongoDB: còn lại = số suất − số người đã trúng.
- **Hỏi thêm: sao không dùng `DECR` rồi kiểm tra âm thì `INCR` lại?** Được, nhưng số đếm có lúc âm, và không chặn được một
  người nhận hai lần. Lua gộp cả hai kiểm tra vào một bước.

## 14. Load shedding: vì sao chủ động trả 503?

- Tải vượt sức chịu thì request xếp hàng, độ trễ tăng, client hết kiên nhẫn và **gửi lại**, tải càng tăng: sập dây chuyền.
- Giới hạn số request đang xử lý trên mỗi instance; vượt thì 503 + `Retry-After` ngay. Phần còn lại vẫn nhanh.
- Chọn ngưỡng bằng Little's Law: đang xử lý = thông lượng × thời gian xử lý. 2.000 req/s × 50ms = 100. Ngưỡng gấp vài
  lần mức đó: vượt nghĩa là đang kẹt.
- Cắt request quá 3 giây: client đã bỏ đi thì xử lý tiếp chỉ tốn tài nguyên.
- Cùng ý: pool MongoDB nhỏ (50) và `waitQueueTimeoutMS=200`. Hết kết nối thì lỗi nhanh, không xếp hàng chờ.
- Health check không bao giờ bị chặn, nếu không bộ cân bằng tải tưởng instance chết và dồn tải sang instance khác.

## 15. Rate limiting

- **Token bucket** mỗi người: tối đa 20 token, nạp 5 token/giây. Cho phép bấm nhanh vài câu liên tiếp, nhưng giữ tốc độ
  trung bình. Hết token: 429 + `Retry-After`.
- So với cửa sổ cố định (đếm theo từng giây): cửa sổ cố định cho dồn gấp đôi ở ranh giới hai cửa sổ.
- Một script Lua (đọc, nạp, trừ, ghi nguyên khối), lấy giờ từ Redis (`TIME`) chứ không từ từng instance (đồng hồ lệch).
- **Redis lỗi thì cho qua (fail-open)**: rate limit là lớp phụ, chặn hết thì người thật cũng không lưu được bài. API
  đăng nhập, thanh toán thì chọn fail-closed.
- Giới hạn theo IP cho API đọc nên đặt ở gateway, trước khi request vào ứng dụng.

## 16. Thứ tự các lớp bảo vệ trên một request

```
request ─► LoadSheddingFilter (đếm trong JVM, rẻ nhất) ─► RateLimitFilter (1 lệnh Redis) ─► handler
            503 nếu quá tải                                 429 nếu người này gửi quá nhanh
```

Nguyên tắc: **lớp rẻ chặn trước**. Không tốn một lệnh Redis cho request mà instance đằng nào cũng sẽ từ chối.

---

## Câu chốt 30 giây

> "Tôi không coi tải cao là một bài toán chung. Tôi tách theo hình dạng của tải: đọc dồn vào một chỗ thì cache 2 tầng và
> gộp tải; ghi nhiều thì gom thành lô qua Redis Stream, mỗi lệnh có điều kiện seq nên ghi lại không sai; nhiều người
> tranh một con số như bộ đếm hay số suất quà thì đưa lên Redis, xử lý nguyên khối bằng Lua. Và khi tải vượt sức chịu,
> hệ thống chủ động từ chối sớm thay vì phục vụ chậm cho tất cả. Mỗi chỗ tôi đều chọn rõ cái gì được phép mất: câu
> trả lời thì không, vài lượt đếm thì được, suất quà thì thà phát thiếu chứ không phát thừa."
