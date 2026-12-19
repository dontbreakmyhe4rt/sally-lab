# Hướng dẫn đọc sally-lab (khoảng 2 giờ)

31 file Java chính, 9 file test. Đọc theo thứ tự dưới đây; mỗi file có chú thích giải thích "vì sao" ngay trong code.

Sơ đồ từng luồng: [`DIAGRAMS.md`](DIAGRAMS.md). Branch `main` chỉ có phần đọc, ghi và chống quá tải. Bộ đếm/thống kê và suất quà nằm ở branch `full-features`.

## 1. Bốn ý cần nhớ

1. **Đọc dồn vào một chỗ** (mọi người mở cùng một form) → cache trong JVM (Caffeine), gộp tải cùng key; Redis có sẵn
   bản khảo sát từ lúc phát hành cho instance mới; cả khảo sát bất biến khi đã mở (hạn chót đặt một lần) nên không cần
   xóa cache, không cần so version.
2. **Ghi nhiều** (mỗi lần chọn đáp án là một lần lưu) → Redis Stream, gom thành `bulkWrite`; mỗi lệnh có điều kiện `seq`
   nên ghi lại hay sai thứ tự đều không sai dữ liệu. (#1)
3. **Bài thi có giới hạn thời gian** → mỗi bài một `deadline` theo giờ server; kiểm tra ngay trong lệnh ghi, cho thêm
   grace; job nộp hộ người bỏ dở; đỉnh tải lúc hết giờ được trải ra trong grace.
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
| `draft:{surveyId:userId}` | Hash | Bản nháp bài làm: `_status`, `_deadline`, `a:{qid}` = `"seq\|thời điểm\|giá trị JSON"`. Hết hạn lúc `deadline` + 10 phút, xóa ngay khi nộp xong |
| `answers:stream` | Stream + group `answer-writers` | Câu trả lời chờ ghi MongoDB |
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

1. `start`: upsert `$setOnInsert` (gọi bao nhiêu lần cũng một document, `deadline` chỉ ghi lần đầu), rồi dựng bản nháp
   trên Redis (chép cả `_deadline`).
2. `saveAnswer`: kiểm tra giá trị theo câu hỏi (lấy từ cache) → script Lua `AnswerDraft#save`: bài còn `IN_PROGRESS`?
   chưa quá `_deadline` + grace? seq mới hơn? ghi bản nháp + `XADD` → trả lời ngay.
   - Không có bản nháp → dựng lại từ MongoDB rồi thử lại.
   - Redis lỗi → ghi thẳng MongoDB.
3. `AnswerStreamConsumer`: đọc tối đa 500 bản ghi → gộp theo câu → `bulkWrite` không theo thứ tự → `XACK` + `XDEL`.
   `reclaim` mỗi 10 giây nhận lại bản ghi treo quá 30 giây; quá 10 lần thì chuyển sang `answers:dead`.
4. `find`: MongoDB gộp với bản nháp.
5. `submit`: kiểm tra bản sao câu trả lời client gửi kèm (nếu có) → **khóa** bản nháp (`SUBMITTING`, từ đây lưu câu bị
   409) → đọc document MongoDB và bản nháp **một lần** → so trong bộ nhớ (`AnswerWrites#newerThan`): câu nào trong bản
   nháp hoặc bản sao có seq lớn hơn MongoDB (bản sao chỉ tính khi chưa quá `deadline + grace`) → kiểm tra câu bắt buộc
   (bỏ qua nếu đã hết giờ) → **một** `findAndModify` (`AnswerWrites#submit`): `$set` các câu còn thiếu + `SUBMITTED`,
   điều kiện `IN_PROGRESS` và seq của từng câu được ghi → không khớp (consumer vừa ghi chen vào) thì đọc lại, tối đa 3 lần
   → **xóa** bản nháp. Lỗi thì mở khóa. Bình thường không có câu nào thiếu: cả lần nộp là 1 lần đọc + 1 lần ghi.
   Khóa trước, xóa sau: xóa trước thì một lần lưu chen vào sẽ dựng lại bản nháp (vẫn IN_PROGRESS) và bị mất.

Chế độ `direct`: bước 2 là một `updateFirst` có điều kiện trên MongoDB (`IN_PROGRESS`, `deadline > now − grace`, seq),
không có bước 3, 4; bước 5 bỏ phần bản nháp (vẫn so bản sao của client, có ích khi request lưu bị 429/503 mà client
chưa gửi lại).

Test: `ResponseFlowTest` (buffered), `DirectResponseFlowTest` (direct, cùng các test), `BufferedAutosaveTest`.

### L4. Hết giờ

- `deadline = min(startedAt + timeLimitSeconds, closesAt)` (`Survey#deadlineFor`), giờ server, trả về khi bắt đầu để
  giao diện đếm ngược.
- `grace` (30 giây, `sally.exam.grace`): request gửi trước giờ nhưng đến muộn vẫn được nhận; đợt nộp dồn lúc hết giờ
  trải ra 30 giây thay vì một giây.
- `AutoSubmitter#submitExpired` (10 giây/lần, mọi instance): tìm tối đa 500 bài `IN_PROGRESS` có `deadline < now − grace`
  (index `{status, deadline}`) → `ResponseService#autoSubmit` cho từng bài (8 bài song song): như nộp thường, không có
  bản sao. Hai instance cùng nộp một bài thì điều kiện `IN_PROGRESS` để một bên thắng.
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
| 7 | `response/AnswerDraft` | Vì sao cần bản nháp; 4 script Lua |
| 8 | `response/AnswerStreamConsumer` | Consumer group, XACK sau khi ghi, reclaim, dead-letter, vì sao không BLOCK |
| 9 | `response/ResponseService` | Hai chế độ; `submitAnswers` (khóa trước, xóa sau), `finish` (so trong bộ nhớ, 1 lần ghi); Redis lỗi thì ghi thẳng; hạn nộp và grace |
| 10 | `response/AutoSubmitter` | Nộp hộ không cần khóa phân tán |
| 11 | `response/AnswerValidator` | Không tin dữ liệu client |
| 12 | `web/LoadSheddingFilter`, `web/RateLimitFilter` | Little's Law; token bucket; fail-open; không giới hạn nộp bài |
| 13 | 9 file test | Đối chiếu mỗi test với L1–L6 |
| 14 | `load/survey-burst.js` | Kịch bản bắn tải; 429 và 503 không tính là lỗi |

## 5. Phá thử: sửa một chỗ, đoán test nào đỏ

| Sửa | Test đỏ |
|---|---|
| `AnswerWrites#newerOnly`: bỏ điều kiện `orOperator(... seq ...)` | `DirectResponseFlowTest.autosave_outOfOrderRequests_...` (buffered vẫn xanh vì Lua đã chặn trước. Nhưng vẫn sai: consumer nhận lại một bản ghi cũ sau khi câu mới đã ghi thì đè mất câu mới) |
| Script `SAVE` trong `AnswerDraft`: bỏ dòng `if current >= ...` | `ResponseFlowTest.autosave_outOfOrderRequests_...` |
| `AnswerStreamConsumer#process`: XACK trước khi `applyAll` | Không test nào đỏ. Vì sao vẫn sai? (consumer chết sau XACK là mất câu) |
| `ResponseService#submitAnswers`: không đọc bản nháp (chỉ so MongoDB với bản sao) | `answersStillOnlyInTheDraft_areSubmitted_evenWithoutTheClientsCopy` |
| `ResponseService#finish`: bỏ `fromClient` khỏi danh sách so | `answersLostWithRedis_areRecoveredFromTheClientsCopy_onSubmit`, `submit_withTheClientsCopy_...` |
| `ResponseService#submitAnswers`: xóa bản nháp TRƯỚC khi nộp thay vì khóa | Không test nào đỏ. Vì sao vẫn sai? (một lần lưu chen vào dựng lại bản nháp IN_PROGRESS, được báo 200, rồi consumer ghi câu đó thì bị chặn vì bài đã SUBMITTED) |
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
| `AnswerDraft#rehydrate`: dựng cả bài đã SUBMITTED | `draft_isDeletedOnSubmit_andLateSavesAreRejectedWithoutRebuildingIt` |
| Script `SAVE`: bỏ dòng kiểm tra `_deadline` | `ResponseFlowTest.autosave_isAcceptedWithinTheGrace_andRejectedAfterIt` (direct vẫn xanh) |
| `ResponseService#finish`: nhận bản sao cả khi đã quá `deadline + grace` | `submit_afterTheGrace_needsNoRequiredAnswers_andIgnoresTheLateCopy` |
| `ResponseService#finish`: luôn kiểm tra câu bắt buộc | `submit_afterTheGrace_...`, `abandonedResponse_...` (job không bao giờ nộp được bài thiếu câu) |
| `RateLimitFilter#isLimitedWrite`: bỏ điều kiện `/submit` | `submit_isNeverRateLimited_...` |
| `SurveyAdminService#open`: bỏ `cache.warmUp` | Không test nào đỏ: Redis đã có bản từ `publish`. Chỉ chậm hơn ở request đầu tiên |
