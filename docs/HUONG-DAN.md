# Hướng dẫn đọc sally-lab (khoảng 2 giờ)

31 file Java chính, 9 file test. Đọc theo thứ tự dưới đây; mỗi file có chú thích giải thích "vì sao" ngay trong code.

Sơ đồ từng luồng: [`DIAGRAMS.md`](DIAGRAMS.md). Branch `main` chỉ có phần đọc, ghi và chống quá tải. Bộ đếm/thống kê và suất quà nằm ở branch `full-features`.

## 1. Bốn ý cần nhớ

1. **Đọc dồn vào một chỗ** (mọi người mở cùng một form) → cache trong JVM (Caffeine), gộp tải cùng key; Redis có sẵn
   bản khảo sát từ lúc phát hành cho instance mới; cả khảo sát bất biến khi đã mở (hạn chót đặt một lần) nên không cần
   xóa cache, không cần so version.
2. **Ghi nhiều** (mỗi lần chọn đáp án là một lần lưu) → Redis Stream, gom thành `bulkWrite`; mỗi lệnh có điều kiện `seq`
   nên ghi lại hay sai thứ tự đều không sai dữ liệu. (#1)
3. **Bài thi có giới hạn thời gian** → mỗi bài một `deadline` theo giờ server; mỗi câu mang giờ nhận `at`, câu update
   chỉ ghi khi `deadline > at − grace`; job nộp hộ người bỏ dở; đỉnh tải lúc hết giờ được trải ra trong grace.
4. **Quá tải** → từ chối sớm: 503 khi quá nhiều request đang xử lý, 429 khi một người gửi quá nhanh. (#3)

## 2. Dữ liệu

**MongoDB**

| Collection | Một document là | Ghi chú |
|---|---|---|
| `surveys` | một khảo sát, câu hỏi nhúng bên trong | Đọc qua cache; chỉ sửa được lúc DRAFT; `timeLimitSeconds`, `closesAt` (đặt lúc mở) |
| `responses` | một bài làm, `_id = surveyId:userId` | `answers.{qid} = {value, seq, at}`, `deadline`; index `{surveyId, status}`, `{status, deadline}` |

**Redis**

| Key | Kiểu | Dùng cho |
|---|---|---|
| `survey:{id}` | String (JSON) | Bản khảo sát đã phát hành; admin ghi một lần lúc mở (TTL tới `closesAt` + 1 ngày), xóa khi đóng tay; đọc khi Caffeine trượt |
| `answers:stream` | Stream + group `answer-writers` | Câu trả lời chờ ghi MongoDB: `rid`, `qid`, `seq`, `v` (JSON), `t` (giờ server lúc nhận). Bản ghi bị xóa ngay khi đã ghi, nên stream chỉ dài bằng độ trễ của consumer. Không có key nào theo từng bài làm |
| `answers:dead` | Stream | Bản ghi hỏng hoặc lỗi quá 10 lần |
| `rl:{userId}` | Hash | Xô token của rate limit |

## 3. Sáu luồng

### L1. Mở form (đọc nhiều)

`SurveyController#get` → `SurveyCache#get` → Caffeine (`LocalCache`) → trượt thì Redis
`survey:{id}` → không có thì MongoDB (không ghi lại Redis).

Test: `SurveyCacheTest`.

### L2. Sửa, mở, đóng khảo sát

`SurveyAdminService#update`: `findAndModify` với điều kiện `status = DRAFT`; đã mở thì 409.

`open`: chỉ từ DRAFT (điều kiện trong `findAndModify`), đặt `closesAt` một lần → `SurveyCache#publish`: một lệnh `SET`
vào Redis, TTL tới `closesAt` + 1 ngày → bỏ bản Caffeine của instance này rồi nạp sẵn. Từ đây cả khảo sát bất biến:
"đang mở" = `status == OPEN && now < closesAt` (`Survey#isOpenAt`), hết giờ tự đóng, không ghi gì. Không cần so version.

`close` (khẩn cấp): `status = CLOSED`, `closesAt` rút về bây giờ → `updateMulti` rút `deadline` của mọi bài đang làm về
bây giờ → `SurveyCache#unpublish` xóa key Redis, bỏ Caffeine. Instance khác thấy sau tối đa 5 giây.

Test: `openSurvey_cannotBeEdited_...`, `draftSurvey_canBeEdited_...`, `closingASurvey_...`, `openingASurvey_publishes...`,
`anOpenSurvey_cannotBeOpenedAgain_...`, `closesAt_mustBe...`, `whenCaffeineMisses_...`, `whenRedisLosesTheCopy_...`.

### L3. Làm bài (ghi nhiều): chế độ `buffered` (mặc định)

1. `start`: upsert `$setOnInsert` (gọi bao nhiêu lần cũng một document, `deadline` chỉ ghi lần đầu). Chỉ MongoDB.
2. `saveAnswer`: kiểm tra giá trị theo câu hỏi (lấy từ cache) → `AnswerQueue#enqueue`: một `XADD` kèm `t` = giờ server
   lúc nhận → trả `saved=true` ("đã nhận") ngay. Không đọc gì, không kiểm tra seq hay trạng thái ở bước này.
   - Redis lỗi → ghi thẳng MongoDB (như direct).
3. `AnswerStreamConsumer`: đọc tối đa 500 bản ghi → gộp theo câu → `bulkWrite` không theo thứ tự → `XACK` + `XDEL`.
   Mỗi lệnh có điều kiện (`AnswerWrites#guarded`): `IN_PROGRESS`, `deadline > t − grace`, seq mới hơn. Request lạc (cũ
   hơn, sau khi nộp, sau giờ, chưa bắt đầu) khớp 0 document: bị bỏ, không lỗi.
   `reclaim` mỗi 10 giây nhận lại bản ghi treo quá 30 giây; quá 10 lần thì chuyển sang `answers:dead`.
4. `find`: đọc MongoDB. Câu vừa lưu vài chục mili giây trước có thể chưa có; client giữ mọi câu của nó nên tự gộp.
5. `submit`: kiểm tra bản sao câu trả lời client gửi kèm (nếu có) → `AnswerQueue#awaitWrittenUpTo(now)`: chờ tới khi
   stream không còn bản ghi có ID ≤ lúc nộp (`XRANGE answers:stream - <now> COUNT 1` rỗng; ID của stream là mili giây Redis
   nhận, consumer xóa bản ghi khi ghi xong), hỏi lại mỗi 50ms, tối đa 2 giây rồi 503; Redis lỗi thì bỏ qua bước này → đọc
   document MongoDB **một lần** → so trong bộ nhớ (`AnswerWrites#newerThan`): câu nào trong bản sao có seq lớn hơn
   MongoDB (bản sao chỉ tính khi chưa quá `deadline + grace`) → kiểm tra câu bắt buộc (bỏ qua nếu đã hết giờ) → **một**
   `findAndModify` (`AnswerWrites#submit`): `$set` các câu còn thiếu + `SUBMITTED`, điều kiện `IN_PROGRESS` và seq của
   từng câu được ghi → không khớp (consumer vừa ghi chen vào) thì đọc lại, tối đa 3 lần. Bình thường không có câu nào
   thiếu: cả lần nộp là 1 lệnh Redis + 1 lần đọc + 1 lần ghi MongoDB. Câu đến sau lúc nộp bị điều kiện `IN_PROGRESS` chặn.

Chế độ `direct`: bước 2 là một `updateFirst` với cùng điều kiện, nên trả lời chính xác ngay (`saved=false` cho request
cũ, 409 khi đã nộp, hết giờ, chưa bắt đầu); không có bước 3; bước 5 không chờ hàng đợi (vẫn so bản sao của client, có
ích khi request lưu bị 429/503 mà client chưa gửi lại).

Test: `ResponseFlowTest` (buffered), `DirectResponseFlowTest` (direct, cùng các test), `BufferedAutosaveTest`.

### L4. Hết giờ

- `deadline = min(startedAt + timeLimitSeconds, closesAt)` (`Survey#deadlineFor`), giờ server, trả về khi bắt đầu để
  giao diện đếm ngược.
- `grace` (30 giây, `sally.exam.grace`): request gửi trước giờ nhưng đến muộn vẫn được nhận; đợt nộp dồn lúc hết giờ
  trải ra 30 giây thay vì một giây.
- `AutoSubmitter#submitExpired` (10 giây/lần, mọi instance): tìm tối đa 500 bài `IN_PROGRESS` có `deadline < now − grace`
  (index `{status, deadline}`) → `ResponseService#autoSubmit` cho từng bài (8 bài song song): như nộp thường, không có
  bản sao. buffered: hỏi `AnswerQueue#writtenUpTo(deadline + grace)` trước; stream còn câu nhận trước mốc đó (consumer bị
  dồn việc) thì bỏ qua, lượt sau thử lại, không chờ trong job. Hai instance cùng nộp một bài thì điều kiện `IN_PROGRESS` để một bên thắng.
- `RateLimitFilter` bỏ qua `/submit`: sát giờ người dùng lưu liên tục, hết token đúng lúc nộp là mất bài.

Test: `start_setsADeadline_...`, `deadline_isCapped...`, `start_afterTheExamWindowCloses_...`,
`autosave_isAcceptedWithinTheGrace_...`, `submit_withinTheGrace_...`, `submit_afterTheGrace_...`,
`abandonedResponse_isSubmittedAutomatically_...` (đều chạy ở cả hai chế độ), `RateLimitTest.submit_isNeverRateLimited_...`.

### L5. Load shedding

`LoadSheddingFilter` (chạy đầu tiên): đếm request đang xử lý; vượt `max-in-flight` → 503 ngay; quá `request-timeout` → 503.
`/actuator` luôn qua.

Test: `LoadSheddingFilterTest` (không cần Docker).

### L6. Rate limit

`RateLimitFilter`: chỉ POST/PUT dưới `/surveys/` có `X-User-Id`, trừ `/submit`. Script Lua token bucket, giờ lấy từ Redis. Hết token → 429
+ `Retry-After`. Redis lỗi hoặc chậm quá 50ms → cho qua.

Test: `RateLimitTest`.

## 4. Thứ tự đọc file

| # | File | Tập trung vào |
|---|---|---|
| 1 | `application.yml` và các `*Properties` | Ý nghĩa từng TTL; mỗi tính năng một lớp properties, tất cả trong package `config` (`SurveyCacheProperties`, `AutosaveProperties`, `ExamProperties`, `ProtectionProperties`) |
| 2 | `survey/Survey`, `Question` | Vì sao một document cho cả form; `isOpenAt`, `deadlineFor`: trạng thái suy ra từ đồng hồ |
| 3 | `cache/LocalCache`, `survey/SurveyCache` | Gộp tải, cache kết quả rỗng, `suppressCancel`; Caffeine → Redis → MongoDB, chỉ admin ghi Redis |
| 4 | `survey/SurveyAdminService` | Chỉ sửa và mở từ DRAFT: bất biến thay cho xóa cache; đóng tay rút hạn nộp |
| 5 | `response/SurveyResponse` | Vì sao `_id = surveyId:userId`; ghi phân tán |
| 6 | `response/AnswerWrites` | Điều kiện seq làm ghi giao hoán, idempotent; `bulkWrite` không theo thứ tự |
| 7 | `response/AnswerQueue` | Vì sao không cần bản nháp; dùng ID của stream để biết hàng đợi đã ghi tới đâu |
| 8 | `response/AnswerStreamConsumer` | Consumer group, XACK sau khi ghi, reclaim, dead-letter, vì sao không BLOCK |
| 9 | `response/ResponseService` | Hai chế độ; `submit` chờ hàng đợi rồi `finish` (so trong bộ nhớ, 1 lần ghi); Redis lỗi thì ghi thẳng; hạn nộp và grace |
| 10 | `response/AutoSubmitter` | Nộp hộ không cần khóa phân tán |
| 11 | `response/AnswerValidator` | Không tin dữ liệu client |
| 12 | `web/LoadSheddingFilter`, `web/RateLimitFilter` | Little's Law; token bucket; fail-open; không giới hạn nộp bài |
| 13 | 9 file test | Đối chiếu mỗi test với L1–L6 |
| 14 | `load/survey-burst.js` | Kịch bản bắn tải; 429 và 503 không tính là lỗi |

## 5. Phá thử: sửa một chỗ, đoán test nào đỏ

| Sửa | Test đỏ |
|---|---|
| `AnswerWrites#guarded`: bỏ điều kiện `orOperator(... seq ...)` | `autosave_outOfOrderRequests_...` (direct luôn đỏ; buffered đỏ khi hai request rơi vào hai lô, thường là vậy: cùng lô thì `latestOnly` đã giữ seq lớn nhất), `lateRequests_...` không đỏ vì còn điều kiện `IN_PROGRESS` |
| `AnswerWrites#guarded`: bỏ điều kiện `deadline` | `autosave_isAcceptedWithinTheGrace_andRejectedAfterIt` (cả hai chế độ) |
| `AnswerWrites#guarded`: so `deadline` với giờ ghi thay vì `at` | Không test nào đỏ (consumer ở test nhanh). Vì sao vẫn sai? (consumer chậm 40 giây lúc hết giờ thì câu nhận trong giờ bị bỏ) |
| `AnswerStreamConsumer#process`: XACK trước khi `applyAll` | Không test nào đỏ. Vì sao vẫn sai? (consumer chết sau XACK là mất câu) |
| `ResponseService#submit`: bỏ `awaitWrittenUpTo` | `submit_waitsForAnswersStillInTheQueue` (400: thiếu câu bắt buộc còn trong hàng đợi) |
| `ResponseService#autoSubmit`: bỏ kiểm tra `writtenUpTo` | Không test nào đỏ. Vì sao vẫn sai? (consumer bị dồn việc lúc hết giờ: job nộp trước, câu nhận trong giờ đến sau bị chặn vì đã SUBMITTED) |
| `ResponseService#finish`: bỏ `fromClient` khỏi danh sách so | `answersLostWithRedis_areRecoveredFromTheClientsCopy_onSubmit`, `submit_withTheClientsCopy_...` |
| `AnswerWrites#newerThan`: bỏ phần so seq, trả về mọi ứng viên | `submit_withAFullCopyThatMatchesTheServer_costsExactlyOneWrite` và hầu hết test nộp bài (câu trùng seq lọt vào lệnh ghi, điều kiện seq của lệnh không khớp, đọc lại 3 lần rồi 503) |
| `AnswerWrites#submit`: bỏ điều kiện seq của từng câu | Không test nào đỏ. Vì sao vẫn sai? (consumer hoặc lần ghi thẳng lúc Redis lỗi ghi bản mới hơn giữa lúc đọc và lúc ghi, rồi lệnh nộp đè bản cũ lên) |
| `ResponseService#clientCopy`: bỏ kiểm tra `survey.question(...)` | `submit_withAnInvalidCopy_...` (và tệ hơn: mã câu lạ được ghép vào đường dẫn trường MongoDB) |
| `ResponseService#start`: dùng `insert` thay cho upsert `$setOnInsert` | `manyConcurrentStarts_...` (19 request lỗi trùng khóa) |
| `ResponseService#finish` và `AnswerWrites#submit`: bỏ nhánh `status == SUBMITTED` và bỏ điều kiện `IN_PROGRESS` | `submit_twice_...` (thời điểm nộp bị ghi lại) |
| `LocalCache#get`: bỏ `defaultIfEmpty` (không cache "không có") | `LocalCacheTest.emptyResult_isCachedToo`, `unknownSurvey_isCachedAsNotFound_...` |
| `LocalCache#get`: bỏ `cache.get(key, ...)`, gọi thẳng loader | `LocalCacheTest.concurrentMisses_...` (100 lần tải thay vì 1) |
| `SurveyCache#loadFromRedisOrMongo`: đọc MongoDB xong ghi lại Redis | `whenRedisLosesTheCopy_...` đỏ. Vì sao còn sai hơn thế? (đọc bản OPEN, admin đóng tay và xóa key, rồi bản OPEN cũ được ghi lại lên Redis tới hết TTL) |
| `SurveyAdminService#update`: bỏ điều kiện `status = DRAFT` | `openSurvey_cannotBeEdited_...`, `draftSurvey_canBeEdited_...` |
| `SurveyCache#unpublish`: bỏ bước `local.evict` | `closingASurvey_isSeenImmediately_...` (vẫn nhận câu trả lời sau khi đóng, tới khi hết TTL Caffeine) |
| `SurveyAdminService#open`: bỏ điều kiện `status = DRAFT` | `anOpenSurvey_cannotBeOpenedAgain_...` (mở lại đổi `closesAt`: bản cache hết bất biến) |
| `ResponseService#start`: `set("deadline", ...)` thay cho `setOnInsert` | `start_setsADeadline_thatRestartingDoesNotReset` (tải lại trang là có thêm giờ) |
| `ResponseService#finish`: nhận bản sao cả khi đã quá `deadline + grace` | `submit_afterTheGrace_needsNoRequiredAnswers_andIgnoresTheLateCopy` |
| `ResponseService#finish`: luôn kiểm tra câu bắt buộc | `submit_afterTheGrace_...`, `abandonedResponse_...` (job không bao giờ nộp được bài thiếu câu) |
| `RateLimitFilter#isLimitedWrite`: bỏ điều kiện `/submit` | `submit_isNeverRateLimited_...` |
| `SurveyAdminService#open`: bỏ `cache.warmUp` | Không test nào đỏ: Redis đã có bản từ `publish`. Chỉ chậm hơn ở request đầu tiên |
