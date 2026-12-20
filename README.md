# sally-lab: nền tảng khảo sát chịu tải cao

Lab ôn phỏng vấn "hệ thống tải cao", dựng lại phần lõi của một nền tảng khảo sát trực tuyến:

- **Đọc nhiều:** đầu đợt khảo sát, hàng chục nghìn người mở CÙNG MỘT form gần như cùng lúc.
- **Ghi nhiều:** mỗi lần người dùng chọn một đáp án, frontend gọi backend **lưu ngay câu đó** (autosave).
- **Bài thi có giới hạn thời gian** (30 phút, 1 giờ): mỗi người có hạn nộp riêng, hết giờ cả ca nộp cùng lúc.

> Branch `main` chỉ giữ phần **đọc và ghi** (cache khảo sát, lưu câu trả lời, nộp bài) và phần chống quá tải.
> Bộ đếm/thống kê (Redis HINCRBY, HyperLogLog, StatsFlusher) và suất quà kiểu flash sale nằm ở branch
> [`full-features`](../../tree/full-features).

**Stack:** Java 17 · Spring Boot 3.5 · **Spring WebFlux** · **MongoDB** (driver reactive) · **Redis** (Lettuce reactive) · Caffeine

## Các bài toán và cách giải

Sơ đồ chi tiết từng luồng (đọc form, mở/đóng, lưu câu, consumer, nộp bài, hết giờ, lớp bảo vệ):
[`docs/DIAGRAMS.md`](docs/DIAGRAMS.md).

```
                 ┌────────────── ĐỌC NHIỀU, CÙNG MỘT KEY ──────────────┐
GET /surveys/{id} ─► Caffeine (trong JVM, 5s) ─miss─► Redis survey:{id} ─miss─► MongoDB
                     gộp các lần tải cùng key (chống stampede), cache cả "không tồn tại" (chống penetration)
admin mở ─► ghi MongoDB (đặt closesAt một lần) ─► SET bản đã mở vào Redis, sống tới closesAt + 1 ngày
                     cả khảo sát bất biến khi đã mở, hết giờ tự đóng theo đồng hồ ─► không xóa cache, không so version

                 ┌────────────── GHI NHIỀU, PHÂN TÁN ──────────────────┐
PUT .../answers/{qid} ─► kiểm tra giá trị ─► XADD vào Redis Stream (kèm at = giờ server) ─► trả lời "đã nhận" ngay
                         consumer group ─► gom 500 câu ─► MongoDB bulkWrite (không theo thứ tự)
                         điều kiện mỗi lệnh: IN_PROGRESS, seq mới > seq cũ, deadline > at − grace
                         (ghi lại bao nhiêu lần, muộn bao lâu cũng đúng). Không có bản nháp: Redis chỉ giữ stream

                 ┌────────────── HẾT GIỜ ──────────────────────────────┐
bắt đầu ─► deadline = min(bây giờ + thời gian làm bài, closesAt), giờ server, $setOnInsert
lưu câu ─► nhận sau deadline + grace (30s) → không được ghi (điều kiện trong câu update)
AutoSubmitter (10s/lần) ─► bài IN_PROGRESS quá deadline + grace ─► stream còn câu nhận trước mốc đó? để lượt sau
                        ─► nộp hộ với những câu MongoDB đang có

                 ┌────────────── NỘP BÀI: 1 LẦN ĐỌC + 1 LẦN GHI ───────┐
submit ─► chờ stream hết bản ghi có ID ≤ lúc nộp (XRANGE - now COUNT 1, thường đúng ngay) ─► đọc MongoDB
       ─► so trong bộ nhớ với bản sao của client ─► 1 findAndModify: $set câu còn thiếu (thường là 0) + SUBMITTED

                 ┌────────────── BẢO VỆ KHI QUÁ TẢI ───────────────────┐
mọi request ─► LoadSheddingFilter (quá N request đang xử lý → 503; quá 3s → 503)
            ─► RateLimitFilter (token bucket mỗi người trên Redis → 429)
```

| Bài toán | Vì sao khó | Cách giải trong lab | File |
|---|---|---|---|
| Hàng chục nghìn người đọc một form | Mọi request đọc cùng một document; cache hết hạn là dồn xuống DB | Cache trong JVM (Caffeine), gộp tải cùng key, cache kết quả rỗng. Redis chỉ được đọc khi Caffeine trượt (vài lần mỗi 5 giây), nên không thành hot key | `survey/SurveyCache` |
| Instance mới (autoscale, deploy) giữa cao điểm; MongoDB đang bận ghi hoặc tạm lỗi | Mọi instance mới cùng đọc MongoDB | **Ghi bản khảo sát vào Redis MỘT lần lúc phát hành**, TTL = tới `closesAt` + 1 ngày. Bản đã mở bất biến nên không cần so version; chỉ admin ghi, đường đọc không ghi Redis nên không có cuộc đua ghi đè | `SurveyCache#publish` |
| Cache reactive dễ viết sai | Mỗi request tự tải (stampede); client ngắt kết nối làm lỗi cả các request đang chờ chung; không biết tỉ lệ trúng | Helper nhỏ `LocalCache`: gộp tải cùng key, cache cả kết quả rỗng, không cache lỗi, `suppressCancel`, metrics `cache.gets{cache=...}` | `cache/LocalCache` |
| Sửa form khi đang có cache | Cache lệch DB | **Không cho sửa khi đã mở** (chỉ sửa lúc DRAFT), hạn chót đặt một lần lúc mở: cả khảo sát bất biến, "đang mở" suy ra từ đồng hồ. Chỉ đóng tay khẩn cấp mới đổi: xóa bản trên Redis, các instance thấy trễ tối đa 5 giây | `SurveyAdminService` |
| Bài thi có giới hạn thời gian | Đồng hồ client không tin được; mở lại bài không được chạy lại đồng hồ; request gửi sát giờ đến muộn | `deadline` riêng mỗi bài, giờ server, ghi bằng `$setOnInsert`; mỗi câu mang `at` = giờ server lúc nhận; điều kiện update `deadline > at − grace` (grace 30 giây) nên consumer ghi muộn cũng đúng | `Survey#deadlineFor`, `AnswerWrites` |
| Người bỏ dở (đóng tab, mất mạng) | Bài treo IN_PROGRESS mãi | Job tự nộp bài quá hạn + grace (index `{status, deadline}`); nộp hết giờ thì không đòi đủ câu bắt buộc | `response/AutoSubmitter` |
| Cả ca thi nộp cùng lúc khi hết giờ | Đỉnh tải lớn nhất, biết trước | Nhận nộp tới `deadline + grace` nên tải trải ra 30 giây; quá tải thì 503 + `Retry-After`, client thử lại trong grace; job nộp hộ phần sót; **nộp bài không bị rate limit** | `RateLimitFilter`, `AutoSubmitter` |
| Mỗi lần chọn đáp án là một lần ghi | Số lần ghi gấp hàng chục lần số người | Mỗi bài làm một document; lưu một câu = một `$set` một trường, có điều kiện | `response/ResponseService` |
| Request đến sai thứ tự | Đáp án cũ đè đáp án mới | `seq` do client tăng dần; chỉ ghi khi seq mới lớn hơn | `ResponseService#saveAnswer` |
| Bấm "bắt đầu", "nộp" nhiều lần | Trùng bài làm, nộp hai lần | `_id = surveyId:userId`; nộp bằng update có điều kiện `IN_PROGRESS → SUBMITTED` | `ResponseService` |
| **#1** MongoDB không chịu nổi số lần ghi câu trả lời | 5.000 lần ghi/giây là 5.000 lượt qua mạng và 5.000 lần ghi nhật ký | Gom ghi: Redis Stream + consumer group, `bulkWrite` không theo thứ tự 500 câu/lô. Lưu một câu chỉ là một `XADD`; mọi kiểm tra (seq, đã nộp, hết giờ) nằm trong câu update của consumer | `response/AnswerQueue`, `AnswerStreamConsumer`, `AnswerWrites` |
| **#1** Consumer chết, bản ghi lỗi | Mất câu trả lời | Ghi xong mới XACK; bản ghi treo quá 30 giây được consumer khác nhận lại; giao quá 10 lần vẫn lỗi thì chuyển sang dead-letter | `AnswerStreamConsumer#reclaim` |
| **#1** Nộp bài khi câu trả lời còn trong hàng đợi | Thiếu câu, hoặc câu đến sau sửa bài đã nộp | ID của Redis Stream là thời điểm nhận (ms) và consumer xóa bản ghi khi đã ghi xong, nên "không còn bản ghi ID ≤ lúc nộp" = mọi câu nhận trước lúc nộp đã ở MongoDB. Nộp chờ điều kiện đó (tối đa 2s, quá thì 503) rồi mới đọc; job nộp hộ thì để lượt sau. Câu đến sau khi nộp bị điều kiện `IN_PROGRESS` chặn | `AnswerQueue#awaitWrittenUpTo`, `ResponseService#submit`, `#autoSubmit` |
| **#1** Redis mất câu đã báo "lưu thành công" (cửa sổ AOF ~1 giây, chuyển sang replica) | Bài nộp thiếu câu | Đối chiếu đầu-cuối: khi nộp, client gửi kèm bản sao câu trả lời; server so trong bộ nhớ theo `seq`, chỉ ghi câu thiếu | `ResponseService#submit`, `AnswerWrites#newerThan` |
| Cả ca nộp cùng lúc, mỗi bài gửi kèm cả danh sách câu trả lời | Biến mỗi câu thành một lệnh ghi: 10.000 bài × 50 câu = nửa triệu lệnh gần như vô ích | So trong bộ nhớ rồi ghi phần chênh lệch cùng lệnh đổi trạng thái: **mỗi lần nộp 1 lần đọc + 1 lần ghi**. Document đổi giữa chừng thì đọc lại, thử tối đa 3 lần | `AnswerWrites#submit` |
| Giữ bản nháp mỗi bài trên Redis để kiểm tra trước và đọc lại cho nhanh | Bộ nhớ tỉ lệ với số người × số câu; thêm một bản dữ liệu phải giữ khớp (khóa, xóa, dựng lại khi mất) | **Không có bản nháp.** Kiểm tra dời vào câu update của consumer; tải lại trang (hiếm) đọc MongoDB, client tự gộp câu nó đang giữ. Redis chỉ giữ stream: bộ nhớ tỉ lệ với độ trễ của consumer, không theo số người. Đổi lại: request lạc nhận 200 rồi bị bỏ (giao diện đã khóa nên hiếm và vô hại) | `response/AnswerQueue` |
| **#3** Tải vượt sức chịu | Hàng đợi dài ra, sập dây chuyền | Giới hạn số request đang xử lý, cắt request quá lâu, trả 503 sớm; pool MongoDB nhỏ, chờ kết nối tối đa 200ms | `web/LoadSheddingFilter`, `application.yml` |
| **#3** Một người (bot) gửi hàng nghìn request | Chiếm sức ghi của mọi người | Token bucket trên Redis cho mỗi người, 429 + `Retry-After`; Redis lỗi thì cho qua | `web/RateLimitFilter` |

## Chạy

```bash
docker compose up -d                 # MongoDB + Redis
./mvnw spring-boot:run               # http://localhost:8080
# thử API: http/requests.http (IntelliJ / VS Code REST Client)
```

Test (cần **Docker**, Testcontainers tự chạy MongoDB và Redis):

```bash
./mvnw test
```

Bắn tải (cần [k6](https://k6.io)):

```bash
k6 run -e BASE=http://localhost:8080 -e SURVEY=<surveyId> load/survey-burst.js
```

## API

| Method | Đường dẫn | Ghi chú |
|---|---|---|
| POST | `/admin/surveys` | Tạo khảo sát (DRAFT), có `timeLimitSeconds` |
| PUT | `/admin/surveys/{id}` | Sửa, chỉ khi còn DRAFT (đã mở: 409) |
| POST | `/admin/surveys/{id}/open` | Mở, chỉ từ DRAFT; body không bắt buộc `{"closesAt": ...}` (mặc định 24 giờ nữa) |
| POST | `/admin/surveys/{id}/close` | Đóng tay khẩn cấp: rút hạn chót và hạn nộp của mọi bài về bây giờ |
| GET | `/surveys/{id}` | Mở form: đọc qua cache |
| POST | `/surveys/{id}/responses` | Bắt đầu làm / mở lại bài dở (header `X-User-Id`); trả về `deadline` |
| PUT | `/surveys/{id}/responses/answers/{qid}` | Lưu một câu: `{"value": ..., "seq": n}` |
| POST | `/surveys/{id}/responses/submit` | Nộp bài (idempotent). Body không bắt buộc: `{"answers": {"q1": {"value": ..., "seq": n}}}` |
| GET | `/surveys/{id}/responses` | Xem bài của mình |

## Test ↔ kịch bản

| Test | Chứng minh |
|---|---|
| `LocalCacheTest.concurrentMisses_forTheSameKey_callTheLoaderOnce` | 100 request cùng key lúc cache trống chỉ tải 1 lần |
| `LocalCacheTest.emptyResult_isCachedToo` / `failedLoad_isNotCached` | Cache cả "không có", không cache lỗi |
| `LocalCacheTest.hitsAndMisses_arePublishedAsMetrics` | Có metrics trúng/trượt |
| `SurveyCacheTest.openSurvey_isServedFromCache_evenAfterItIsGoneFromTheDatabase` | Đọc form không chạm DB |
| `SurveyCacheTest.openSurvey_cannotBeEdited_soCachedCopiesAreNeverStale` | Đã mở thì không sửa được: cache không bao giờ cũ |
| `SurveyCacheTest.draftSurvey_canBeEdited_andIsFrozenOnceOpened` | Sửa được lúc DRAFT, mở rồi thì khóa |
| `SurveyCacheTest.closingASurvey_isSeenImmediately_byTheInstanceThatClosedIt` | Đóng khảo sát: instance xử lý thấy ngay |
| `SurveyCacheTest.unknownSurvey_isCachedAsNotFound_toProtectTheDatabase` | Id rác không xuống DB lần nữa |
| `SurveyCacheTest.openingASurvey_publishesItToRedis_untilADayAfterItCloses` | Mở khảo sát là có ngay bản trên Redis, sống tới `closesAt` + 1 ngày |
| `SurveyCacheTest.whenCaffeineMisses_theSurveyIsReadFromRedis_notMongo` | Instance mới đọc Redis, không chạm MongoDB |
| `SurveyCacheTest.whenRedisLosesTheCopy_theSurveyIsReadFromMongo` | Redis mất bản thì đọc MongoDB; đường đọc không ghi lại Redis |
| `SurveyCacheTest.closingASurvey_removesTheRedisCopy_andEndsEveryonesTime` | Đóng tay: xóa bản trên Redis, rút hạn nộp của mọi bài |
| `SurveyCacheTest.anOpenSurvey_cannotBeOpenedAgain_soItsDeadlineNeverMoves` / `closesAt_mustBeInTheFuture_...` | Hạn chót đặt một lần, hợp lệ |
| `SurveyCacheTest.draftSurvey_isNotPublishedToRedis` | Khảo sát chưa mở (DRAFT) không lên Redis |
| `ResponseFlowTest.autosave_outOfOrderRequests_keepTheLatestAnswer` | Request cũ đến muộn không đè |
| `ResponseFlowTest.autosave_eachQuestionIsAnIndependentField` | Mỗi câu một trường, chuẩn hóa giá trị |
| `ResponseFlowTest.autosave_invalidValues_areRejected` | Kiểm tra theo định nghĩa câu hỏi |
| `ResponseFlowTest.submit_twice_isIdempotent_andLocksTheAnswers` | Nộp 2 lần trả kết quả cũ, nộp rồi không sửa được |
| `ResponseFlowTest.submit_withTheClientsCopy_fillsInAnswersTheServerNeverReceived` | Câu server chưa nhận được bổ sung từ bản sao khi nộp |
| `ResponseFlowTest.submit_anOlderClientCopy_doesNotOverwriteANewerAnswer` | Bản sao cũ (tab cũ) không đè câu mới hơn |
| `ResponseFlowTest.submit_withAnInvalidCopy_isRejected_andTheResponseStaysEditable` | Bản sao sai thì 400, bài không bị khóa |
| `ResponseFlowTest.manyConcurrentStarts_forTheSameUser_createOneDocument` | 20 request song song → 1 document |
| `ResponseFlowTest.submit_withAFullCopyThatMatchesTheServer_costsExactlyOneWrite` | Nộp kèm cả danh sách mà chỉ tốn đúng 1 lệnh ghi MongoDB (đếm bằng `MongoCommandLog`) |
| `ResponseFlowTest.start_setsADeadline_thatRestartingDoesNotReset` / `deadline_isCappedByTheEndOfTheExamWindow` | Hạn nộp theo giờ server, không chạy lại; không quá hạn chót đợt thi |
| `ResponseFlowTest.start_afterTheExamWindowCloses_isRejected` | Hết giờ là tự đóng, không ai phải bấm |
| `ResponseFlowTest.autosave_beforeStarting_writesNothing` | Chưa bắt đầu thì không ghi gì, không tạo bài làm |
| `ResponseFlowTest.autosave_isAcceptedWithinTheGrace_andRejectedAfterIt` | Request sát giờ vẫn được ghi; quá grace thì không (direct: 409) |
| `ResponseFlowTest.submit_withinTheGrace_stillWritesTheClientsCopy` / `submit_afterTheGrace_needsNoRequiredAnswers_andIgnoresTheLateCopy` | Bản sao chỉ được ghi trong grace; hết giờ thì nộp những gì có |
| `ResponseFlowTest.abandonedResponse_isSubmittedAutomatically_withTheAnswersSavedInTime` | Job nộp hộ người bỏ dở, với các câu đã nhận trong giờ |
| `DirectResponseFlowTest` (chạy lại mọi test của `ResponseFlowTest`) | Hai chế độ autosave cho cùng kết quả trong MongoDB |
| `BufferedAutosaveTest.answers_reachMongo_inTheBackground_andTheStreamIsDrained` | #1 Câu trả lời tới MongoDB qua stream |
| `BufferedAutosaveTest.recordAbandonedByADeadConsumer_isReclaimed_andWritten` | #1 Consumer chết: bản ghi được nhận lại |
| `BufferedAutosaveTest.malformedRecord_goesToTheDeadLetterStream_withoutBlockingOthers` | #1 Bản ghi hỏng không chặn hàng đợi |
| `BufferedAutosaveTest.answersLostWithRedis_areRecoveredFromTheClientsCopy_onSubmit` | #1 Redis mất câu đã báo thành công: nộp kèm bản sao thì đủ câu |
| `BufferedAutosaveTest.submit_waitsForAnswersStillInTheQueue` | Consumer chậm, nộp không kèm bản sao: nộp chờ hàng đợi nên vẫn đủ câu |
| `BufferedAutosaveTest.lateRequests_areAccepted_butNeverWritten` | Lưu sau khi nộp: 200 nhưng không sửa được bài |
| `BufferedAutosaveTest.autosave_keepsNoPerResponseStateInRedis` | Redis không giữ gì theo từng bài làm |
| `RateLimitTest.tooManyWritesFromOneUser_get429WithRetryAfter_andOtherUsersAreUnaffected` | #3 Spam bị chặn, người khác không ảnh hưởng |
| `RateLimitTest.submit_isNeverRateLimited_evenWhenTheBucketIsEmpty` | #3 Hết token vẫn nộp được bài |
| `LoadSheddingFilterTest` (3 test, không cần Docker) | #3 Quá ngưỡng trả 503 ngay; request quá lâu bị cắt; health check luôn qua |

## Ngoài phạm vi (để nói khi được hỏi sâu)

- **Xuất Excel bất đồng bộ** (phần thứ hai của câu chuyện SALLY): xem `docs/interview-notes.md`, câu 8.
- **Rate limiting, xác thực:** lab nhận diện người dùng bằng header `X-User-Id`.
- **Sharding MongoDB:** câu 6.
- **Bộ đếm trên Redis (hot key), HyperLogLog, flash sale suất quà:** code ở branch `full-features`; lý thuyết ở câu 7 và
  câu 13 của `docs/interview-notes.md`.

## Điểm cần để ý khi build lần đầu (code chưa được build trên máy soạn)

1. **`@Scheduled` trả về `Mono`** (`AnswerStreamConsumer#reclaim`, `AutoSubmitter#submitExpired`) cần Spring Framework 6.1+ (Boot 3.5 có 6.2). Nếu báo lỗi, đổi thành
   `void` và gọi `.block()` bên trong.
2. **Testcontainers cần Docker.** Không có Docker thì `mvn test` lỗi ở bước khởi động container.
3. **Upsert đồng thời cùng `_id`:** test `manyConcurrentStarts...` dựa vào việc MongoDB (4.2+) tự thử lại upsert khi trùng khóa.
   Nếu thấy `DuplicateKeyException`, bắt lỗi đó trong `ResponseService#start` và đọc lại document.
4. **Đường dẫn map trong query** (`answers.q1.seq`): Spring Data ánh xạ được khóa của Map. Nếu báo lỗi đường dẫn, đổi kiểu
   `answers` sang `org.bson.Document`.
5. **API stream của Spring Data Redis** (`AnswerStreamConsumer`): dùng `pending(key, group, range, count)` và
   `claim(key, group, consumer, minIdle, ids...)`. Nếu phiên bản không có, thay bằng lệnh `XAUTOCLAIM` trong script Lua.
6. **`ReactiveMongoTemplate#bulkOps`** cần Spring Data MongoDB 4.1+ (Boot 3.5 có 4.5).
