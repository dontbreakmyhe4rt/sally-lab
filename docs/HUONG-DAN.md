# Hướng dẫn đọc sally-lab (khoảng 2,5 giờ)

42 file Java chính, 10 file test. Đọc theo thứ tự dưới đây; mỗi file có chú thích giải thích "vì sao" ngay trong code.

## 1. Năm ý cần nhớ

1. **Đọc dồn vào một chỗ** (mọi người mở cùng một form) → cache trong JVM (Caffeine), gộp tải cùng key; Redis có sẵn
   bản khảo sát từ lúc phát hành cho instance mới; nội dung bất biến khi đã mở nên không cần xóa cache.
2. **Ghi nhiều** (mỗi lần chọn đáp án là một lần lưu) → Redis Stream, gom thành `bulkWrite`; mỗi lệnh có điều kiện `seq`
   nên ghi lại hay sai thứ tự đều không sai dữ liệu. (#1)
3. **Ghi dồn vào một chỗ** (mọi người cùng tăng một bộ đếm) → Redis, chép định kỳ sang MongoDB.
4. **Nhiều người tranh một con số** (N suất quà) → Lua trên Redis, cờ hết suất trong JVM, MongoDB chốt cuối. (#2)
5. **Quá tải** → từ chối sớm: 503 khi quá nhiều request đang xử lý, 429 khi một người gửi quá nhanh. (#3)

## 2. Dữ liệu

**MongoDB**

| Collection | Một document là | Ghi chú |
|---|---|---|
| `surveys` | một khảo sát, câu hỏi nhúng bên trong | Đọc qua cache; chỉ sửa được lúc DRAFT |
| `responses` | một bài làm, `_id = surveyId:userId` | `answers.{qid} = {value, seq, at}`; index `{surveyId, status}` |
| `survey_stats` | ảnh chụp bộ đếm của một khảo sát | Do StatsFlusher ghi bằng `$max` |
| `reward_winners` | một người đã nhận quà, `_id = surveyId:userId` | Nguồn sự thật cho số suất đã phát |

**Redis**

| Key | Kiểu | Dùng cho |
|---|---|---|
| `survey:{id}` | String (JSON) | Bản khảo sát đã phát hành; chỉ admin ghi lúc mở/đóng, đọc khi Caffeine trượt |
| `stats:{id}` | Hash | `views`, `started`, `answerSaves`, `submitted`, `opt:{qid}:{lựa chọn}` |
| `uv:{id}` | HyperLogLog | Người xem duy nhất |
| `stats:dirty` | Set | Khảo sát có số liệu mới, chờ chép |
| `draft:{surveyId:userId}` | Hash | Bản nháp bài làm: `_status`, `s:{qid}` seq, `v:{qid}` giá trị, `t:{qid}` thời điểm |
| `answers:stream` | Stream + group `answer-writers` | Câu trả lời chờ ghi MongoDB |
| `answers:dead` | Stream | Bản ghi hỏng hoặc lỗi quá 10 lần |
| `reward:{id}:left` / `reward:{id}:winners` | String / Set | Số suất còn lại / người đã nhận |
| `rl:{userId}` | Hash | Xô token của rate limit |

## 3. Bảy luồng

### L1. Mở form (đọc nhiều)

`SurveyController#get` → `SurveyCache#get` → Caffeine (`LocalCache`) → trượt thì Redis
`survey:{id}` → không có thì MongoDB (không ghi lại Redis). Sau đó `StatsCounter#viewed` tăng `views` và thêm userId vào
HyperLogLog. Lỗi Redis ở bước đếm chỉ được log.

Test: `SurveyCacheTest`.

### L2. Sửa, mở, đóng khảo sát

`SurveyAdminService#update`: `findAndModify` với điều kiện `status = DRAFT`; đã mở thì 409. Nội dung bất biến khi đã mở,
nên cache không bao giờ giữ nội dung cũ. `open` / `close`: ghi MongoDB → `SurveyCache#publish` ghi bản mới vào Redis
bằng script `PUBLISH_IF_NEWER` (chỉ ghi khi version lớn hơn bản đang có) → bỏ bản Caffeine của instance này. Instance
khác thấy sau tối đa 5 giây (TTL Caffeine) và nạp từ Redis. `open` nạp sẵn Caffeine và số suất quà. Bản nháp không lên
Redis.

Test: `openSurvey_cannotBeEdited_...`, `draftSurvey_canBeEdited_...`, `closingASurvey_...`, `openingASurvey_publishes...`,
`whenCaffeineMisses_...`, `whenRedisLosesTheCopy_...`, `anOlderVersion_...`.

### L3. Làm bài (ghi nhiều): chế độ `buffered` (mặc định)

1. `start`: upsert `$setOnInsert` (chỉ lần tạo mới mới đếm `started`), rồi dựng bản nháp trên Redis.
2. `saveAnswer`: kiểm tra giá trị theo câu hỏi (lấy từ cache) → script Lua `AnswerDraft#save`: bài còn `IN_PROGRESS`?
   seq mới hơn? ghi bản nháp + `XADD` → trả lời ngay.
   - Không có bản nháp → dựng lại từ MongoDB rồi thử lại.
   - Redis lỗi → ghi thẳng MongoDB.
3. `AnswerStreamConsumer`: đọc tối đa 500 bản ghi → gộp theo câu → `bulkWrite` không theo thứ tự → `XACK` + `XDEL`.
   `reclaim` mỗi 10 giây nhận lại bản ghi treo quá 30 giây; quá 10 lần thì chuyển sang `answers:dead`.
4. `find`: MongoDB gộp với bản nháp.
5. `submit`: kiểm tra bản sao câu trả lời client gửi kèm (nếu có) → khóa bản nháp → đẩy hết câu trong bản nháp
   **và bản sao của client** xuống MongoDB trong một `bulkWrite` → kiểm tra câu bắt buộc → `findAndModify`
   `IN_PROGRESS → SUBMITTED` → đánh dấu bản nháp đã nộp. Lỗi thì mở khóa. Bản sao là đối chiếu đầu-cuối: Redis mất câu
   đã báo "lưu thành công" thì câu đó vẫn có ở client và được bổ sung khi nộp.

Chế độ `direct`: bước 2 là một `updateFirst` có điều kiện trên MongoDB, không có bước 3, 4; bước 5 bỏ phần bản nháp
(vẫn ghi bản sao của client, có ích khi request lưu bị 429/503 mà client chưa gửi lại).

Test: `ResponseFlowTest` (buffered), `DirectResponseFlowTest` (direct, cùng các test), `BufferedAutosaveTest`.

### L4. Bộ đếm (ghi nhiều, dồn vào một chỗ)

`StatsCounter` tăng trên Redis và thêm id vào `stats:dirty`. `StatsFlusher` (5 giây/lần) `SPOP` các id, đọc tổng, ghi MongoDB
bằng `$max`. `StatsService#get` trả số lớn hơn giữa hai nơi. `rebuild` đếm lại từ `responses`.

Test: `StatsTest`.

### L5. Nhận quà (nhiều người tranh N suất)

`RewardService#claim`: cờ hết suất trong JVM? → đã nộp bài? (đọc MongoDB theo `_id`) → script Lua `CLAIM`
(đã nhận? còn suất? trừ, ghi tên) → `WON` thì ghi `reward_winners`; ghi lỗi thì `RELEASE` trả suất. Chưa khởi tạo
(Redis mất dữ liệu) → `initialize`: còn lại = số suất − số người trúng trên MongoDB. Mở khảo sát thì khởi tạo sẵn.

Test: `RewardTest`.

### L6. Load shedding

`LoadSheddingFilter` (chạy đầu tiên): đếm request đang xử lý; vượt `max-in-flight` → 503 ngay; quá `request-timeout` → 503.
`/actuator` luôn qua.

Test: `LoadSheddingFilterTest` (không cần Docker).

### L7. Rate limit

`RateLimitFilter`: chỉ POST/PUT dưới `/surveys/` có `X-User-Id`. Script Lua token bucket, giờ lấy từ Redis. Hết token → 429
+ `Retry-After`. Redis lỗi hoặc chậm quá 50ms → cho qua.

Test: `RateLimitTest`.

## 4. Thứ tự đọc file

| # | File | Tập trung vào |
|---|---|---|
| 1 | `application.yml` và các `*Properties` | Ý nghĩa từng TTL; mỗi tính năng một lớp properties, tất cả trong package `config` (`SurveyCacheProperties`, `AutosaveProperties`, `StatsProperties`, `RewardProperties`, `ProtectionProperties`) |
| 2 | `survey/Survey`, `Question` | Vì sao một document cho cả form |
| 3 | `cache/LocalCache`, `survey/SurveyCache` | Gộp tải, cache kết quả rỗng, `suppressCancel`; Caffeine → Redis → MongoDB, chỉ admin ghi Redis |
| 4 | `survey/SurveyAdminService` | Chỉ sửa lúc DRAFT: bất biến thay cho xóa cache |
| 5 | `response/SurveyResponse` | Vì sao `_id = surveyId:userId`; ghi phân tán |
| 6 | `response/AnswerWrites` | Điều kiện seq làm ghi giao hoán, idempotent; `bulkWrite` không theo thứ tự |
| 7 | `response/AnswerDraft` | Vì sao cần bản nháp; 4 script Lua |
| 8 | `response/AnswerStreamConsumer` | Consumer group, XACK sau khi ghi, reclaim, dead-letter, vì sao không BLOCK |
| 9 | `response/ResponseService` | Hai chế độ; `submitBuffered`; Redis lỗi thì ghi thẳng |
| 10 | `response/AnswerValidator` | Không tin dữ liệu client |
| 11 | `stats/StatsCounter` | Vì sao Redis; "đếm là việc phụ" |
| 12 | `stats/StatsFlusher` | Vì sao `$max` thay vì `$inc` |
| 13 | `stats/StatsService` | Đọc từ hai nơi; tính lại |
| 14 | `reward/RewardService` | Javadoc đầu class; 3 script Lua; ghi kép Redis → MongoDB |
| 15 | `web/LoadSheddingFilter`, `web/RateLimitFilter` | Little's Law; token bucket; fail-open |
| 16 | 9 file test | Đối chiếu mỗi test với L1–L7 |
| 17 | `load/survey-burst.js` | Kịch bản bắn tải; 429 và 503 không tính là lỗi |

## 5. Phá thử: sửa một chỗ, đoán test nào đỏ

| Sửa | Test đỏ |
|---|---|
| `AnswerWrites#newerOnly`: bỏ điều kiện `orOperator(... seq ...)` | `DirectResponseFlowTest.autosave_outOfOrderRequests_...` (buffered vẫn xanh vì Lua đã chặn trước. Nhưng vẫn sai: consumer nhận lại một bản ghi cũ sau khi câu mới đã ghi thì đè mất câu mới) |
| Script `SAVE` trong `AnswerDraft`: bỏ dòng `if current >= ...` | `ResponseFlowTest.autosave_outOfOrderRequests_...` |
| `AnswerStreamConsumer#process`: XACK trước khi `applyAll` | Không test nào đỏ. Vì sao vẫn sai? (consumer chết sau XACK là mất câu) |
| `ResponseService#submitBuffered`: bỏ bước đẩy bản nháp | `submit_twice_...` có thể đỏ (thiếu câu bắt buộc nếu consumer chưa kịp ghi) |
| `ResponseService#submitBuffered`: chỉ đẩy bản nháp, bỏ `fromClient` | `answersLostWithRedis_areRecoveredFromTheClientsCopy_onSubmit`, `submit_withTheClientsCopy_...` |
| `ResponseService#clientCopy`: bỏ kiểm tra `survey.question(...)` | `submit_withAnInvalidCopy_...` (và tệ hơn: mã câu lạ được ghép vào đường dẫn trường MongoDB) |
| Script `CLAIM` trong `RewardService`: tách thành GET rồi DECR bằng hai lệnh riêng | `manyConcurrentClaims_...` (có lúc phát quá 5 suất) |
| `RewardService#initialize`: đặt còn lại = số suất (không trừ người đã trúng) | `whenRedisLosesTheQuota_...` |
| `ResponseService#start`: luôn gọi `counter.started` (bỏ kiểm tra `getUpsertedId`) | `manyConcurrentStarts_...` (đếm 20 thay vì 1) |
| `ResponseService#submit`: bỏ nhánh `status == SUBMITTED` và bỏ điều kiện `IN_PROGRESS` | `submit_twice_...` (đếm 2) |
| `LocalCache#get`: bỏ `defaultIfEmpty` (không cache "không có") | `LocalCacheTest.emptyResult_isCachedToo`, `unknownSurvey_isCachedAsNotFound_...` |
| `LocalCache#get`: bỏ `cache.get(key, ...)`, gọi thẳng loader | `LocalCacheTest.concurrentMisses_...` (100 lần tải thay vì 1) |
| Script `PUBLISH_IF_NEWER`: bỏ phần so version, luôn `SET` | `anOlderVersion_neverOverwritesANewerCopy` (bản OPEN cũ đè bản CLOSED) |
| `SurveyCache#loadFromRedisOrMongo`: đọc MongoDB xong ghi lại Redis | `whenRedisLosesTheCopy_...` đỏ. Vì sao còn sai hơn thế? (đọc bản OPEN, admin đóng, rồi bản OPEN cũ đè lên Redis tới hết TTL 30 ngày) |
| `SurveyAdminService#update`: bỏ điều kiện `status = DRAFT` | `openSurvey_cannotBeEdited_...`, `draftSurvey_canBeEdited_...` |
| `SurveyAdminService#modify`: bỏ `cache.evict` | `closingASurvey_...` (vẫn nhận câu trả lời sau khi đóng, tới khi hết TTL) |
| `SurveyAdminService#open`: bỏ `cache.warmUp` | `openSurvey_isServedFromCache_...` (khảo sát chưa nằm sẵn trong cache, xóa khỏi DB là 404) |
| `StatsService#get`: chỉ đọc Redis | `whenRedisLosesTheCounters_...` |
