# Câu hỏi phỏng vấn: SALLY (đọc nhiều, ghi nhiều)

Tự trả lời to trước, rồi mới đọc gợi ý. Con số trong lab là ví dụ; khi phỏng vấn, nói con số thật hoặc nói rõ là ước lượng.

> Branch `main` chỉ có code đọc, ghi và chống quá tải. Câu 7 (bộ đếm), câu 13 (flash sale) và các dòng về bộ đếm, suất
> quà trong câu 10: code ở branch `full-features`. Vẫn nên ôn vì hay bị hỏi.

---

## 1. Kể về hệ thống chịu tải cao anh từng làm

> "Nền tảng khảo sát trực tuyến. Tải có hai đặc điểm. Thứ nhất, **dồn theo đợt và đọc cùng một chỗ**: khi gửi thông báo
> đợt khảo sát, hàng chục nghìn người mở cùng một form trong vài phút. Thứ hai, **ghi rất nhiều**: frontend lưu ngay mỗi
> câu trả lời khi người dùng chọn, nên một người làm 20 câu là 20 lần ghi, cộng thêm bộ đếm lượt xem, lượt bắt đầu, lượt nộp.
>
> Tôi tách ba loại tải và giải từng loại:
> - đọc định nghĩa form: cache trong JVM, vì nội dung khảo sát bất biến khi đã mở;
> - lưu câu trả lời: mỗi bài làm một document, lưu một câu là một update một trường, có điều kiện;
> - bộ đếm: đếm trên Redis vì mọi người cùng tăng một con số, rồi định kỳ chép sang MongoDB."

Ước lượng tải khi không có số đo (nói được phép tính là ghi điểm):
- 50.000 người nhận thông báo, 30% mở trong 10 phút đầu: 15.000 / 600 giây = **25 người/giây**, đỉnh phút đầu gấp 5–10 lần.
- Mỗi người: 1 lần mở form + 1 lần bắt đầu + 20 câu + 1 lần nộp ≈ **23 request**, trong đó **21 là ghi**.
- Đỉnh: 125–250 người/giây × 23 ≈ **3.000–6.000 request/giây**, phần lớn là ghi câu trả lời.

## 2. Cache định nghĩa khảo sát: Caffeine trước, Redis sau, và vì sao Redis không thành hot key?

Dữ liệu **nhỏ, đọc cực nhiều, ai đọc cũng như nhau, và bất biến khi đã mở**: đúng hình mẫu của cache trong JVM.

- **Vì sao không chỉ Redis:** mọi lượt mở form VÀ mọi lần lưu câu (phải đọc câu hỏi để kiểm tra) đọc **cùng một key**.
  Một key nằm trên một node, thêm node không chia được tải. 25.000 lần/giây × 4KB ≈ 100MB/s (~800Mbps) ra từ một node,
  sát trần card mạng 1Gbps; lại tranh tài nguyên với stream của đường ghi. Các cách chữa hot key (đọc
  replica, nhân bản key, client-side caching) rốt cuộc đều là giữ một bản trong JVM.
- **Vì sao vẫn có Redis sau Caffeine, và ghi sẵn ngay lúc phát hành:** khảo sát do người dùng soạn rồi phát hành, nên
  lúc phát hành là lúc biết chắc dữ liệu cuối cùng. Ghi vào Redis ngay lúc đó (write-through khi publish):
  - instance mới (autoscale đúng cao điểm, deploy lại) nạp từ Redis, không dồn vào MongoDB đang bận ghi;
  - MongoDB tạm lỗi thì instance mới vẫn có định nghĩa khảo sát để phục vụ.
  Redis chỉ được đọc khi Caffeine trượt: mỗi instance vài lần mỗi 5 giây, nên **không thành hot key**.
- **Chỉ admin ghi Redis, đường đọc không ghi.** Nếu đường đọc ghi lại bản vừa đọc từ MongoDB: request A đọc bản OPEN,
  admin đóng và xóa bản trên Redis, rồi A ghi lại bản OPEN cũ, Redis giữ bản sai tới hết TTL. Một bên ghi thì hết đua.
  Redis mất key thì đọc MongoDB, chậm hơn chứ không sai.
- **Phần khó của cache là xóa, không phải số tầng.** Thay vì Pub/Sub và xóa hai lần, tôi loại bỏ vấn đề: nội dung chỉ sửa
  được lúc DRAFT, đã mở thì 409 (muốn đổi thì tạo khảo sát mới). Cũng đúng nghiệp vụ: đổi câu hỏi khi đã có người trả
  lời làm lệch kết quả.
- **Trạng thái mở/đóng cũng không cần ghi:** bài thi có hạn chót `closesAt`, đặt một lần lúc mở. "Đang mở" suy ra từ đồng
  hồ (`status == OPEN && now < closesAt`), nên cả document bất biến: ghi Redis một lần bằng `SET`, TTL tới `closesAt`
  + 1 ngày, **không cần so version**. Đóng tay chỉ dành cho khẩn cấp: xóa key Redis, instance khác thấy trễ tối đa 5 giây,
  và hạn nộp của mọi bài đã bị rút về lúc đóng nên vài giây trễ đó vô hại.
- **Vì sao TTL Redis dài như vậy:** đường đọc không ghi lại Redis, nên key hết hạn giữa đợt thi thì mọi instance mới lại dồn
  vào MongoDB. TTL ở đây chỉ để dọn rác, không để làm mới dữ liệu; vì vậy nó đi theo vòng đời khảo sát.

> "Dữ liệu bất biến nên tôi ghi vào Redis một lần lúc phát hành, không cần xóa cache, không cần so version: trạng thái
> mở/đóng suy ra từ hạn chót. Hot path dừng ở cache trong JVM, Redis chỉ đỡ instance mới và lúc MongoDB gặp sự cố. Phần
> khó của cache là xóa, và tôi bỏ được nó bằng cách cho dữ liệu bất biến."

**Tổ chức trong code:** phần dễ sai nhất (gộp tải cùng key, cache cả kết quả rỗng, không cache lỗi, `suppressCancel`)
tách thành một helper nhỏ `LocalCache`, có test riêng và metrics `cache.gets{cache=surveys, result=hit|miss}`. Không
dựng cả bean quản lý cache vì chỉ có một, hai cache.
Không dùng `@Cacheable` vì với Mono, gộp tải và kết quả rỗng nằm khuất trong proxy, khó thấy và khó test.

Phân biệt với phía ghi: cache trong JVM chỉ giải bài toán **đọc**. Câu trả lời của người dùng thì cần chỗ dùng chung và
bền (Redis Stream rồi MongoDB): gom trong bộ nhớ JVM thì instance chết là mất.

## 3. Cache stampede xử lý thế nào?

- `AsyncCache.get(key, loader)` của Caffeine: trong một JVM, nhiều request cùng key chỉ tải **một lần**, các request khác
  chờ chung một future. Cả cụm còn tối đa N lần đọc DB (N = số instance).
- Nạp sẵn cache khi **mở** khảo sát, trước khi gửi thông báo.
- Avalanche (nhiều key hết hạn cùng lúc): với cache trong JVM, mỗi lần hết hạn chỉ là MỘT lần đọc DB của một instance
  (đã gộp tải), nên không thành vấn đề. Cache dùng chung (Redis) thì cộng độ lệch ngẫu nhiên vào TTL.
- Chi tiết kỹ thuật hay bị hỏi: future được chia sẻ nên dùng `Mono.fromFuture(..., suppressCancel = true)`. Một client ngắt
  kết nối không được hủy future mà người khác đang chờ.

## 4. Autosave mỗi câu: ghi thẳng hay gom lại ghi theo lô?

Lab có cả hai, chọn bằng `sally.autosave.mode`, và một bộ test hành vi chạy cho cả hai chế độ.

| | `direct`: ghi thẳng MongoDB | `buffered`: Redis Stream rồi `bulkWrite` (mặc định) |
|---|---|---|
| Mỗi lần lưu | Một update có điều kiện, ~1–5ms | Một lệnh `XADD`, dưới 1ms |
| Số lần ghi MongoDB | Bằng số lần lưu | 500 câu/lô thành một `bulkWrite`; đổi ý nhiều lần trong lô chỉ còn một lệnh |
| Độ bền | Ghi xong là bền | Phụ thuộc Redis (AOF `everysec`: mất tối đa ~1 giây khi Redis sập) |
| Phản hồi khi lưu | Chính xác: đã lưu, request cũ, đã nộp, hết giờ | Chỉ "đã nhận"; request lạc bị bỏ lúc ghi |
| Đọc lại bài | Đọc MongoDB | Đọc MongoDB (có thể chậm vài chục mili giây; client tự gộp) |
| Độ phức tạp | Thấp | Consumer group, nhận lại bản ghi, dead-letter, nộp bài phải chờ hàng đợi |

Câu trả lời mẫu:

> "Ban đầu ghi thẳng MongoDB, vì mỗi người ghi document của mình nên không có điểm nóng. Khi số lần lưu lên vài nghìn
> mỗi giây, nút cổ chai là số lượt ghi: mỗi lần lưu là một lượt qua mạng và một lần ghi nhật ký. Tôi chuyển sang ghi
> Redis Stream rồi gom 500 câu thành một `bulkWrite`. Hai điều làm cách này an toàn: điều kiện `seq` làm mọi lần ghi
> idempotent và giao hoán được, nên dùng được bulkWrite không theo thứ tự và ghi lại không sai; và ghi xong mới XACK,
> nên consumer chết thì bản ghi được giao lại."

Giảm số lần ghi từ phía client cũng quan trọng: **debounce** ô tự luận (gõ xong 500ms–1s mới gửi).

### 4a. Gom ghi thì kiểm tra seq, trạng thái, hạn nộp ở đâu? Tải lại trang có thấy câu vừa chọn không?

Tất cả nằm trong **câu update của consumer**: `IN_PROGRESS`, seq mới hơn, `deadline > at − grace`, với `at` là giờ
server lúc NHẬN request (đi kèm bản ghi trong stream). Vì so với `at` chứ không với lúc ghi, consumer chậm bao lâu cũng
đúng. Request lạc (cũ hơn, sau khi nộp, sau giờ) vẫn nhận 200 "đã nhận" rồi bị bỏ lúc ghi; giao diện đã khóa khi nộp
hoặc hết giờ nên việc này hiếm và vô hại. Client tự đặt seq nên không cần server báo "request cũ".

Tải lại trang đọc MongoDB. Câu vừa chọn vài chục mili giây trước có thể chưa có, nhưng client vốn giữ mọi câu của nó (để
gửi kèm khi nộp) nên tự gộp. Tải lại trang hiếm, không đáng giữ thêm một bản nháp trên Redis.

**Vì sao bỏ bản nháp?** Phiên bản đầu có một hash `draft:{bài làm}` trên Redis: script Lua kiểm tra trước rồi ghi bản nháp
+ XADD, đọc bài làm thì gộp bản nháp. Nó đem lại phản hồi tức thì và read-your-writes, nhưng tốn bộ nhớ theo số người ×
số câu, và là một bản dữ liệu nữa phải giữ khớp: dựng lại khi mất, khóa khi nộp, xóa sau khi nộp, thứ tự khóa/xóa sai là
mất câu. Đổi lấy hai thứ client đã tự làm được thì không đáng. Bỏ đi, Redis chỉ còn stream: bộ nhớ tỉ lệ với độ trễ của
consumer, không theo số người.

### 4b. Nộp bài khi câu trả lời còn nằm trong hàng đợi?

Phải chắc mọi câu nhận **trước lúc nộp** đã xuống MongoDB rồi mới đọc. Không cần lưu gì thêm để biết điều đó:
- ID của bản ghi Redis Stream bắt đầu bằng mili giây Redis nhận nó; consumer xóa bản ghi (XDEL) ngay khi đã ghi.
- Nên "không còn bản ghi ID ≤ lúc nộp" (`XRANGE answers:stream - <now> COUNT 1` rỗng) = mọi câu nhận trước lúc nộp đã ở
  MongoDB (hoặc đã vào dead-letter).

Các bước:
1. Chờ điều kiện trên, hỏi lại mỗi 50ms, tối đa 2 giây rồi 503 (client thử lại trong grace). Bình thường đúng ngay lần
   hỏi đầu. Redis lỗi thì bỏ qua bước này: lúc đó autosave cũng đang ghi thẳng MongoDB, và còn bản sao của client.
2. Đọc document **một lần**, so trong bộ nhớ với bản sao của client: lấy những câu có `seq` lớn hơn MongoDB. Bình
   thường không có câu nào.
3. **Một** `findAndModify`: `$set` các câu còn thiếu + `IN_PROGRESS → SUBMITTED`, điều kiện `IN_PROGRESS` và `seq` của
   từng câu được ghi. Không khớp (consumer vừa ghi chen vào) thì đọc lại và tính lại, tối đa 3 lần.

Câu đến SAU lúc nộp thì consumer ghi vào bài đã SUBMITTED: điều kiện `IN_PROGRESS` làm nó khớp 0 document.

Job nộp hộ thì không chờ: hỏi đúng điều kiện đó với mốc `deadline + grace` (câu nhận sau mốc này đằng nào cũng bị bỏ);
chưa xong thì để lượt sau 10 giây.

Đánh đổi: stream dùng chung, nên khi consumer bị dồn việc thì người nộp chờ cả phần của người khác, bằng đúng độ trễ
của consumer. Đó cũng là con số cần theo dõi (độ dài stream, tuổi bản ghi cũ nhất).

**Gửi kèm cả danh sách câu trả lời có làm nghẽn lúc hết giờ không?** Không, nếu không biến mỗi câu thành một lệnh ghi.
Mỗi bài vài KB, 10.000 bài trong 30 giây grace chỉ khoảng 1MB/s. Thứ đắt là lệnh ghi; so trong bộ nhớ thì mỗi lần nộp
chỉ 1 lần đọc + 1 lần ghi, nhẹ ở ghi, phần còn lại là đọc theo `_id` (rất rẻ). Phía client: hết giờ thì khóa giao diện
rồi nộp sau một độ trễ ngẫu nhiên vài giây để rải tải trong grace.

### 4c. Consumer chết giữa chừng?

- Consumer group: mỗi bản ghi chỉ giao cho một consumer; bản ghi đã giao mà chưa XACK nằm trong danh sách chờ (PEL).
- Ghi MongoDB xong mới XACK. Chết trước khi XACK thì sau 30 giây consumer khác nhận lại (`XPENDING` + `XCLAIM`) và ghi
  lại. Ghi lại không sai vì có điều kiện `seq`.
- Giao quá 10 lần vẫn lỗi (bản ghi hỏng): chuyển sang stream `answers:dead`, XACK, để không chặn cả hàng đợi.
- Không dùng `XREADGROUP BLOCK`: Lettuce dùng chung một kết nối cho cả ứng dụng, lệnh BLOCK sẽ chặn các lệnh khác.

### 4d. Redis sập thì sao?

Lưu câu trả lời tự chuyển sang ghi thẳng MongoDB. An toàn vì điều kiện `seq` nằm trong câu update của MongoDB: Redis trở
lại, bản ghi cũ trong stream có seq nhỏ hơn không đè được câu đã ghi thẳng.

### 4e. Vậy gom ghi có đảm bảo không mất dữ liệu không?

Không tuyệt đối, và phải nói thẳng: server trả 200 khi câu mới nằm trong stream trên Redis. Nếu Redis mất dữ liệu trước khi consumer
ghi xuống MongoDB thì câu đó mất:
- Redis chết, AOF `everysec`: mất tối đa ~1 giây ghi.
- Master chết, chuyển sang replica (sao chép bất đồng bộ): mất phần replica chưa nhận.

Các trường hợp khác đều đã chặn: consumer chết (giao lại), ghi lặp (điều kiện seq), MongoDB sập lâu (bản ghi nằm chờ trong
stream rồi được giao lại; lỗi quá 10 lần thì vào dead-letter), bị 429/503 (server không báo thành công).

**Cách bịt: đối chiếu đầu-cuối (end-to-end).** Trình duyệt luôn giữ đủ câu trả lời trên màn hình. Khi nộp, client gửi
kèm bản sao `{qid: {value, seq}}`. Server kiểm tra hợp lệ như autosave, so trong bộ nhớ với MongoDB, ghi phần thiếu
cùng lệnh đổi trạng thái, với CÙNG điều kiện seq:
- Câu server chưa có: được bổ sung.
- Câu server có bản mới hơn hoặc bằng (tab cũ, client lạc hậu): giữ nguyên.
- Bản sao sai: 400, bài chưa nộp, người dùng sửa tiếp được.

Vì sao không chỉ bật `appendfsync always` hay `WAIT`? `always` làm mỗi lần ghi chờ đĩa, mất phần lớn lợi ích của Redis;
`WAIT` chỉ giảm rủi ro khi chuyển sang replica, không loại bỏ được (Redis không đồng thuận như `w:majority`). Đối chiếu
đầu-cuối thì rẻ (thêm một body khi nộp) và đúng cả khi lỗi nằm ở chỗ không ngờ tới. Đây là lập luận "end-to-end
argument": đảm bảo cuối cùng phải đặt ở hai đầu, các tầng giữa chỉ để nhanh.

Còn một khe nhỏ: người dùng đóng trình duyệt **trước khi nộp** và Redis mất dữ liệu cùng lúc, thì lần sau mở lại thấy
câu đó trống và phải chọn lại; không quay lại thì job nộp hộ lúc hết giờ, thiếu câu đó. Với khảo sát là chấp nhận được.
Bài thi quan trọng thì client lưu bản sao vào localStorage để mở lại vẫn còn; dữ liệu tiền thì không dùng ghi đệm.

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

## 7. Bộ đếm: vì sao Redis? Mất dữ liệu thì sao? (code: branch `full-features`)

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
| Đọc form | Caffeine vẫn phục vụ; khi trượt thì đọc Redis lỗi và chuyển sang MongoDB (gộp tải nên không dồn). Mở/đóng khảo sát vẫn chạy, chỉ không ghi được bản Redis |
| Lưu câu trả lời | Chế độ buffered tự chuyển sang ghi thẳng MongoDB (chậm hơn, vẫn đúng); nộp bài tạm lỗi |
| Nhận quà (`full-features`) | Báo lỗi, người dùng bấm lại sau; không bao giờ phát thừa |
| Rate limit | Cho qua (fail-open); lớp load shedding vẫn bảo vệ instance |
| Bộ đếm (`full-features`) | Mất các lượt đếm trong lúc sập (timeout 300ms, lỗi chỉ log); đọc số liệu dùng ảnh chụp MongoDB |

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

> "MongoDB nhanh khi dùng đúng cách. Hàng chục nghìn người đọc cùng một document thì tôi chặn bằng cache trong JVM. Redis
> chỉ đặt trước MongoDB cho đúng những việc MongoDB làm kém: hàng nghìn người cùng sửa một con số, và gom nhiều lần ghi
> nhỏ thành ít lần ghi lớn."

## 13. Flash sale: N suất, hàng nghìn người tranh (code: branch `full-features`)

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

## 17. Bài thi có giới hạn thời gian (30 phút, 1 giờ): thiết kế thế nào?

- **Hạn nộp riêng mỗi bài, theo giờ server:** `deadline = min(startedAt + timeLimit, closesAt)`, ghi bằng `$setOnInsert`
  lúc bắt đầu. Không tin đồng hồ client; tải lại trang không làm đồng hồ chạy lại. API trả `deadline` để giao diện tự
  đếm ngược.
- **Chặn ghi ngay trong lệnh ghi:** mỗi câu mang `at` = giờ server lúc nhận; điều kiện `deadline > at − grace` nằm
  trong câu update (direct ghi ngay, buffered thì consumer ghi sau). Không có khoảng hở giữa kiểm tra và ghi, và consumer
  ghi muộn bao lâu cũng không làm mất câu nhận trong giờ.
- **Grace (30 giây):** request gửi trước giờ nhưng đến muộn vì mạng vẫn được nhận. Không có nó, câu cuối thí sinh chọn
  sát giờ bị mất.
- **Hết giờ thì nộp những gì có:** không đòi đủ câu bắt buộc. Client tự nộp kèm bản sao; người bỏ dở (đóng tab, mất mạng)
  thì job `AutoSubmitter` nộp hộ sau grace, khi hàng đợi đã ghi xong các câu nhận trước `deadline + grace`. Mọi instance cùng chạy job, không khóa phân tán: đổi trạng thái là update có
  điều kiện `IN_PROGRESS`, hai bên nộp cùng bài thì một bên thắng.
- **Đỉnh tải thật là lúc hết giờ, và biết trước:** 10.000 người thi cùng ca thì đúng giờ cả ca nộp trong vài giây.
  - nhận nộp tới `deadline + grace`, nên tải trải ra 30 giây (~330 lượt/giây thay vì 10.000 trong một giây);
  - quá tải thì 503 + `Retry-After`, client thử lại trong grace; job nộp hộ phần sót;
  - **nộp bài không bị rate limit**: sát giờ người dùng lưu liên tục, hết token đúng lúc nộp là mất bài;
  - biết trước giờ cao điểm nên tăng số instance trước giờ kết thúc ca.

> "Bài thi có hạn chót cố định nên trạng thái suy ra từ đồng hồ; bản cache bất biến hoàn toàn. Mỗi bài có `deadline` riêng
> theo giờ server; mỗi câu mang giờ nhận, điều kiện hạn nộp nằm trong câu update, kèm grace cho độ trễ mạng. Đỉnh tải thật là
> lúc hết giờ: tôi trải nó ra trong grace, trả 503 kèm Retry-After để client thử lại, có job nộp hộ người bỏ dở, và không
> để rate limit chặn việc nộp bài."

---

## Câu chốt 30 giây

> "Tôi không coi tải cao là một bài toán chung. Tôi tách theo hình dạng của tải: đọc dồn vào một chỗ thì cache trong
> JVM, gộp tải, và cho dữ liệu bất biến để khỏi phải xóa cache; ghi nhiều thì gom thành lô qua Redis Stream, mỗi lệnh có
> điều kiện seq nên ghi lại không sai; bài thi hết giờ thì cả ca nộp cùng lúc, nên tôi trải đỉnh đó ra bằng khoảng grace; nhiều người tranh một con số như bộ đếm hay số suất quà thì đưa lên Redis, xử lý
> nguyên khối bằng Lua. Và khi tải vượt sức chịu, hệ thống chủ động từ chối sớm thay vì phục vụ chậm cho tất cả. Mỗi chỗ
> tôi đều chọn rõ cái gì được phép mất: câu trả lời thì không, vài lượt đếm thì được, suất quà thì thà phát thiếu chứ
> không phát thừa."
