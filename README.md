# sally-lab: nền tảng khảo sát chịu tải cao

Lab ôn phỏng vấn "hệ thống tải cao", dựng lại phần lõi của một nền tảng khảo sát trực tuyến:

- **Đọc nhiều:** đầu đợt khảo sát, hàng chục nghìn người mở CÙNG MỘT form gần như cùng lúc.
- **Ghi nhiều:** mỗi lần người dùng chọn một đáp án, frontend gọi backend **lưu ngay câu đó** (autosave), cộng thêm
  bộ đếm lượt xem, lượt bắt đầu, lượt nộp, phân bố đáp án.

**Stack:** Java 17 · Spring Boot 3.5 · **Spring WebFlux** · **MongoDB** (driver reactive) · **Redis** (Lettuce reactive) · Caffeine

## Các bài toán và cách giải

```
                 ┌────────────── ĐỌC NHIỀU, CÙNG MỘT KEY ──────────────┐
GET /surveys/{id} ─► Caffeine (trong JVM, 5s) ─miss─► Redis survey:{id} ─miss─► MongoDB
                     gộp các lần tải cùng key (chống stampede), cache cả "không tồn tại" (chống penetration)
admin mở / đóng ─► ghi MongoDB ─► ghi bản mới vào Redis ngay (chỉ admin ghi, chỉ ghi version mới hơn)
                     nội dung khảo sát bất biến khi đã mở ─► không cần xóa cache khắp nơi

                 ┌────────────── GHI NHIỀU, PHÂN TÁN ──────────────────┐
PUT .../answers/{qid} ─► Redis (1 script Lua): kiểm tra seq, ghi bản nháp, XADD vào stream ─► trả lời ngay
                         consumer group ─► gom 500 câu ─► MongoDB bulkWrite (không theo thứ tự)
                         điều kiện mỗi lệnh: status = IN_PROGRESS và seq mới > seq cũ (ghi lại bao nhiêu lần cũng đúng)

                 ┌────────────── GHI NHIỀU, DỒN VÀO MỘT CHỖ (hot key) ─┐
mọi request ─► Redis HINCRBY stats:{id} / PFADD uv:{id} ─► StatsFlusher 5s/lần ─► MongoDB ($max, idempotent)

                 ┌────────────── NHIỀU NGƯỜI TRANH MỘT SUẤT (flash sale) ┐
POST .../reward ─► cờ "hết suất" trong JVM ─► Redis Lua (còn suất? trừ, ghi tên) ─► MongoDB (khóa duy nhất)

                 ┌────────────── BẢO VỆ KHI QUÁ TẢI ───────────────────┐
mọi request ─► LoadSheddingFilter (quá N request đang xử lý → 503; quá 3s → 503)
            ─► RateLimitFilter (token bucket mỗi người trên Redis → 429)
```

| Bài toán | Vì sao khó | Cách giải trong lab | File |
|---|---|---|---|
| Hàng chục nghìn người đọc một form | Mọi request đọc cùng một document; cache hết hạn là dồn xuống DB | Cache trong JVM (Caffeine), gộp tải cùng key, cache kết quả rỗng. Redis chỉ được đọc khi Caffeine trượt (vài lần mỗi 5 giây), nên không thành hot key | `survey/SurveyCache` |
| Instance mới (autoscale, deploy) giữa cao điểm; MongoDB đang bận ghi hoặc tạm lỗi | Mọi instance mới cùng đọc MongoDB | **Ghi bản khảo sát vào Redis ngay lúc phát hành** (và ghi lại lúc đóng). Chỉ admin ghi, script Lua chỉ ghi version mới hơn; đường đọc không ghi Redis nên không có cuộc đua ghi đè | `SurveyCache#publish` |
| Mỗi nơi tự dựng cache riêng | TTL rải rác trong code, cache không giới hạn làm đầy heap, không biết tỉ lệ trúng | Một bean `LocalCaches` tạo mọi cache theo tên khai báo trong `sally.cache.specs`; bắt buộc `max-size`; tự đăng ký metrics `cache.gets{cache=...}` | `cache/LocalCaches`, `cache/LocalCache` |
| Sửa form khi đang có cache | Cache lệch DB | **Không cho sửa khi đã mở** (chỉ sửa lúc DRAFT): nội dung bất biến thì cache không bao giờ cũ. Chỉ trạng thái mở/đóng còn đổi, các instance thấy trễ tối đa 5 giây | `SurveyAdminService#update` |
| Mỗi lần chọn đáp án là một lần ghi | Số lần ghi gấp hàng chục lần số người | Mỗi bài làm một document; lưu một câu = một `$set` một trường, có điều kiện | `response/ResponseService` |
| Request đến sai thứ tự | Đáp án cũ đè đáp án mới | `seq` do client tăng dần; chỉ ghi khi seq mới lớn hơn | `ResponseService#saveAnswer` |
| Bấm "bắt đầu", "nộp" nhiều lần | Trùng bài làm, đếm trùng | `_id = surveyId:userId`; nộp bằng update có điều kiện `IN_PROGRESS → SUBMITTED` | `ResponseService` |
| Mọi người cùng tăng một bộ đếm | Hot key trên một document MongoDB | Đếm trên Redis, chép tổng sang MongoDB định kỳ | `stats/StatsCounter`, `StatsFlusher` |
| Đếm người xem duy nhất | Lưu từng userId rất tốn bộ nhớ | HyperLogLog: ~12KB mỗi khảo sát, sai số ~0,81% | `StatsCounter#viewed` |
| Redis mất dữ liệu, bộ đếm lệch | Số liệu sai | Đọc lấy số lớn hơn giữa Redis và MongoDB; tính lại started/submitted từ dữ liệu gốc | `StatsService` |
| **#1** MongoDB không chịu nổi số lần ghi câu trả lời | 5.000 lần ghi/giây là 5.000 lượt qua mạng và 5.000 lần ghi nhật ký | Gom ghi: Redis Stream + consumer group, `bulkWrite` không theo thứ tự 500 câu/lô; bản nháp trên Redis để người dùng đọc lại thấy ngay | `response/AnswerDraft`, `AnswerStreamConsumer`, `AnswerWrites` |
| **#1** Consumer chết, bản ghi lỗi | Mất câu trả lời | Ghi xong mới XACK; bản ghi treo quá 30 giây được consumer khác nhận lại; giao quá 10 lần vẫn lỗi thì chuyển sang dead-letter | `AnswerStreamConsumer#reclaim` |
| **#1** Nộp bài khi câu trả lời còn trong hàng đợi | Thiếu câu, hoặc câu đến sau sửa bài đã nộp | Khóa bản nháp → đẩy hết câu xuống MongoDB → đổi trạng thái | `ResponseService#submitBuffered` |
| **#1** Redis mất câu đã báo "lưu thành công" (cửa sổ AOF ~1 giây, chuyển sang replica) | Bài nộp thiếu câu | Đối chiếu đầu-cuối: khi nộp, client gửi kèm bản sao câu trả lời; server bổ sung câu thiếu bằng cùng điều kiện `seq` | `ResponseService#submit`, `SubmitRequest` |
| **#2** Hàng nghìn người tranh N suất quà | Hot key, phát quá số suất | Lua trên Redis kiểm tra và trừ nguyên khối; hết suất thì JVM trả lời luôn; MongoDB khóa duy nhất là chốt cuối | `reward/RewardService` |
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
| POST | `/admin/surveys` | Tạo khảo sát (DRAFT) |
| PUT | `/admin/surveys/{id}` | Sửa, chỉ khi còn DRAFT (đã mở: 409) |
| POST | `/admin/surveys/{id}/open` · `/close` | Mở (nạp sẵn cache) · đóng |
| POST | `/admin/surveys/{id}/stats/rebuild` | Tính lại bộ đếm từ dữ liệu gốc |
| GET | `/surveys/{id}` | Mở form: đọc qua cache, đếm lượt xem |
| POST | `/surveys/{id}/responses` | Bắt đầu làm / mở lại bài dở (header `X-User-Id`) |
| PUT | `/surveys/{id}/responses/answers/{qid}` | Lưu một câu: `{"value": ..., "seq": n}` |
| POST | `/surveys/{id}/responses/submit` | Nộp bài (idempotent). Body không bắt buộc: `{"answers": {"q1": {"value": ..., "seq": n}}}` |
| POST | `/surveys/{id}/reward` | Nhận quà sau khi nộp: `WON`, `ALREADY_WON`, `SOLD_OUT` |
| GET | `/surveys/{id}/reward` | Số suất còn lại, mình đã nhận chưa |
| GET | `/surveys/{id}/responses` | Xem bài của mình |
| GET | `/surveys/{id}/stats` | Số liệu |

## Test ↔ kịch bản

| Test | Chứng minh |
|---|---|
| `LocalCachesTest.concurrentMisses_forTheSameKey_callTheLoaderOnce` | 100 request cùng key lúc cache trống chỉ tải 1 lần |
| `LocalCachesTest.emptyResult_isCachedToo` / `failedLoad_isNotCached` | Cache cả "không có", không cache lỗi |
| `LocalCachesTest.everyCache_publishesMetrics_taggedWithItsName` | Mọi cache có metrics trúng/trượt |
| `SurveyCacheTest.openSurvey_isServedFromCache_evenAfterItIsGoneFromTheDatabase` | Đọc form không chạm DB |
| `SurveyCacheTest.openSurvey_cannotBeEdited_soCachedCopiesAreNeverStale` | Đã mở thì không sửa được: cache không bao giờ cũ |
| `SurveyCacheTest.draftSurvey_canBeEdited_andIsFrozenOnceOpened` | Sửa được lúc DRAFT, mở rồi thì khóa |
| `SurveyCacheTest.closingASurvey_isSeenImmediately_byTheInstanceThatClosedIt` | Đóng khảo sát: instance xử lý thấy ngay |
| `SurveyCacheTest.unknownSurvey_isCachedAsNotFound_toProtectTheDatabase` | Id rác không xuống DB lần nữa |
| `SurveyCacheTest.openingASurvey_publishesItToRedis_rightAway` | Mở khảo sát là có ngay bản trên Redis |
| `SurveyCacheTest.whenCaffeineMisses_theSurveyIsReadFromRedis_notMongo` | Instance mới đọc Redis, không chạm MongoDB |
| `SurveyCacheTest.whenRedisLosesTheCopy_theSurveyIsReadFromMongo` | Redis mất bản thì đọc MongoDB; đường đọc không ghi lại Redis |
| `SurveyCacheTest.closingASurvey_overwritesTheRedisCopy` / `anOlderVersion_neverOverwritesANewerCopy` | Đóng thì ghi lại; bản cũ đến muộn không đè bản mới |
| `SurveyCacheTest.draftSurvey_isNotPublishedToRedis` | Bản nháp không lên Redis |
| `ResponseFlowTest.autosave_outOfOrderRequests_keepTheLatestAnswer` | Request cũ đến muộn không đè |
| `ResponseFlowTest.autosave_eachQuestionIsAnIndependentField` | Mỗi câu một trường, chuẩn hóa giá trị |
| `ResponseFlowTest.autosave_invalidValues_areRejected` | Kiểm tra theo định nghĩa câu hỏi |
| `ResponseFlowTest.submit_twice_isIdempotent_andCountedOnce_andLocksTheAnswers` | Nộp 2 lần chỉ đếm 1, nộp rồi không sửa được |
| `ResponseFlowTest.submit_withTheClientsCopy_fillsInAnswersTheServerNeverReceived` | Câu server chưa nhận được bổ sung từ bản sao khi nộp |
| `ResponseFlowTest.submit_anOlderClientCopy_doesNotOverwriteANewerAnswer` | Bản sao cũ (tab cũ) không đè câu mới hơn |
| `ResponseFlowTest.submit_withAnInvalidCopy_isRejected_andTheResponseStaysEditable` | Bản sao sai thì 400, bài không bị khóa |
| `ResponseFlowTest.manyConcurrentStarts_forTheSameUser_createOneDocument_andCountOnce` | 20 request song song → 1 document |
| `StatsTest.views_andUniqueViewers_areCountedInRedis_andFlushedToMongo` | Đếm trên Redis, chép sang MongoDB |
| `StatsTest.whenRedisLosesTheCounters_theMongoSnapshotStillAnswers` | Redis mất dữ liệu vẫn còn số liệu |
| `StatsTest.rebuild_recomputesStartedAndSubmitted_fromTheResponses` | Bộ đếm là dữ liệu dẫn xuất, tính lại được |
| `DirectResponseFlowTest` (chạy lại mọi test của `ResponseFlowTest`) | Hai chế độ autosave cho cùng hành vi |
| `BufferedAutosaveTest.answers_reachMongo_inTheBackground_andTheStreamIsDrained` | #1 Câu trả lời tới MongoDB qua stream |
| `BufferedAutosaveTest.recordAbandonedByADeadConsumer_isReclaimed_andWritten` | #1 Consumer chết: bản ghi được nhận lại |
| `BufferedAutosaveTest.malformedRecord_goesToTheDeadLetterStream_withoutBlockingOthers` | #1 Bản ghi hỏng không chặn hàng đợi |
| `BufferedAutosaveTest.whenTheDraftIsLost_itIsRebuiltFromMongo_andOldRequestsAreStillRejected` | #1 Mất bản nháp: dựng lại từ MongoDB |
| `BufferedAutosaveTest.answersLostWithRedis_areRecoveredFromTheClientsCopy_onSubmit` | #1 Redis mất câu đã báo thành công: nộp kèm bản sao thì đủ câu |
| `RewardTest.manyConcurrentClaims_neverGiveOutMoreThanTheQuota` | #2 20 người tranh 5 suất: đúng 5 người trúng |
| `RewardTest.sameUserClickingManyTimes_getsOnlyOneSlot` | #2 Bấm 10 lần chỉ tốn 1 suất |
| `RewardTest.claimingBeforeSubmitting_isRejected` | #2 Chưa nộp bài thì không nhận được |
| `RewardTest.whenRedisLosesTheQuota_itIsRebuiltFromTheWinnersInMongo` | #2 Redis mất dữ liệu: không phát thừa |
| `RateLimitTest.tooManyWritesFromOneUser_get429WithRetryAfter_andOtherUsersAreUnaffected` | #3 Spam bị chặn, người khác không ảnh hưởng |
| `LoadSheddingFilterTest` (3 test, không cần Docker) | #3 Quá ngưỡng trả 503 ngay; request quá lâu bị cắt; health check luôn qua |

## Ngoài phạm vi (để nói khi được hỏi sâu)

- **Xuất Excel bất đồng bộ** (phần thứ hai của câu chuyện SALLY): xem `docs/interview-notes.md`, câu 8.
- **Rate limiting, xác thực:** lab nhận diện người dùng bằng header `X-User-Id`.
- **Sharding MongoDB:** câu 6.

## Điểm cần để ý khi build lần đầu (code chưa được build trên máy soạn)

1. **`@Scheduled` trả về `Mono`** (`StatsFlusher#flush`) cần Spring Framework 6.1+ (Boot 3.5 có 6.2). Nếu báo lỗi, đổi thành
   `void` và gọi `.block()` bên trong.
2. **Testcontainers cần Docker.** Không có Docker thì `mvn test` lỗi ở bước khởi động container.
3. **Upsert đồng thời cùng `_id`:** test `manyConcurrentStarts...` dựa vào việc MongoDB (4.2+) tự thử lại upsert khi trùng khóa.
   Nếu thấy `DuplicateKeyException`, bắt lỗi đó trong `ResponseService#start` và đọc lại document.
4. **Đường dẫn map trong query** (`answers.q1.seq`): Spring Data ánh xạ được khóa của Map. Nếu báo lỗi đường dẫn, đổi kiểu
   `answers` sang `org.bson.Document`.
5. **API stream của Spring Data Redis** (`AnswerStreamConsumer`): dùng `pending(key, group, range, count)` và
   `claim(key, group, consumer, minIdle, ids...)`. Nếu phiên bản không có, thay bằng lệnh `XAUTOCLAIM` trong script Lua.
6. **`ReactiveMongoTemplate#bulkOps`** cần Spring Data MongoDB 4.1+ (Boot 3.5 có 4.5).
