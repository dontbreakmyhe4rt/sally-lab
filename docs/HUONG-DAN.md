# Hướng dẫn đọc sally-lab (khoảng 1,5 giờ)

23 file Java chính, 4 file test. Đọc theo thứ tự dưới đây; mỗi file có chú thích giải thích "vì sao" ngay trong code.

## 1. Ba ý cần nhớ

1. **Đọc dồn vào một chỗ** (mọi người mở cùng một form) → cache 2 tầng, gộp tải cùng key.
2. **Ghi phân tán** (mỗi người lưu câu trả lời của mình) → ghi thẳng MongoDB, mỗi lần một trường, có điều kiện.
3. **Ghi dồn vào một chỗ** (mọi người cùng tăng một bộ đếm) → Redis, chép định kỳ sang MongoDB.

## 2. Dữ liệu

**MongoDB**

| Collection | Một document là | Ghi chú |
|---|---|---|
| `surveys` | một khảo sát, câu hỏi nhúng bên trong | Đọc qua cache, sửa rất ít |
| `responses` | một bài làm, `_id = surveyId:userId` | `answers.{qid} = {value, seq, at}`; index `{surveyId, status}` |
| `survey_stats` | ảnh chụp bộ đếm của một khảo sát | Do StatsFlusher ghi bằng `$max` |

**Redis**

| Key | Kiểu | Dùng cho |
|---|---|---|
| `survey:{id}` | String (JSON) | Cache tầng 2; giá trị `__NOT_FOUND__` cho id không tồn tại |
| `stats:{id}` | Hash | `views`, `started`, `answerSaves`, `submitted`, `opt:{qid}:{lựa chọn}` |
| `uv:{id}` | HyperLogLog | Người xem duy nhất |
| `stats:dirty` | Set | Khảo sát có số liệu mới, chờ chép |
| kênh `survey-invalidated` | Pub/Sub | Báo mọi instance xóa cache tầng 1 |

## 3. Bốn luồng

### L1. Mở form (đọc nhiều)

`SurveyController#get` → `SurveyCache#get`: Caffeine → Redis → MongoDB. Sau đó `StatsCounter#viewed` tăng `views` và thêm
userId vào HyperLogLog. Lỗi Redis ở bước đếm chỉ được log.

Test: `SurveyCacheTest`.

### L2. Sửa khảo sát (làm mới cache)

`SurveyAdminService#update` → `findAndModify` trên MongoDB → `SurveyCache#invalidate`: xóa tầng 1, xóa Redis, Pub/Sub; chờ
1 giây; làm lại lần nữa. Mở khảo sát (`open`) thì nạp sẵn cache SAU khi xóa xong.

Test: `updatingSurvey_invalidatesBothCacheLayers_immediately`.

### L3. Làm bài (ghi nhiều, phân tán)

1. `start`: upsert `$setOnInsert`, chỉ lần tạo mới mới đếm `started`.
2. `saveAnswer`: kiểm tra giá trị theo câu hỏi (lấy từ cache) → `updateFirst` có điều kiện `IN_PROGRESS` và `seq` lớn hơn.
   Khớp 0 → đọc lại để báo: chưa bắt đầu (409), đã nộp (409), hay request cũ (`saved: false`).
3. `submit`: kiểm tra câu bắt buộc → `findAndModify` `IN_PROGRESS → SUBMITTED` → đếm `submitted` và phân bố đáp án.
   Đã nộp rồi thì trả kết quả cũ, không đếm thêm.

Test: `ResponseFlowTest`.

### L4. Bộ đếm (ghi nhiều, dồn vào một chỗ)

`StatsCounter` tăng trên Redis và thêm id vào `stats:dirty`. `StatsFlusher` (5 giây/lần) `SPOP` các id, đọc tổng, ghi MongoDB
bằng `$max`. `StatsService#get` trả số lớn hơn giữa hai nơi. `rebuild` đếm lại từ `responses`.

Test: `StatsTest`.

## 4. Thứ tự đọc file

| # | File | Tập trung vào |
|---|---|---|
| 1 | `application.yml` | Ý nghĩa từng TTL |
| 2 | `survey/Survey`, `Question` | Vì sao một document cho cả form |
| 3 | `survey/SurveyCache` | Toàn bộ javadoc đầu class; `get`, `invalidate` |
| 4 | `survey/SurveyAdminService` | Sửa DB trước, xóa cache sau |
| 5 | `response/SurveyResponse` | Vì sao `_id = surveyId:userId`; ghi phân tán |
| 6 | `response/ResponseService` | 3 câu update có điều kiện |
| 7 | `response/AnswerValidator` | Không tin dữ liệu client |
| 8 | `stats/StatsCounter` | Vì sao Redis; "đếm là việc phụ" |
| 9 | `stats/StatsFlusher` | Vì sao `$max` thay vì `$inc` |
| 10 | `stats/StatsService` | Đọc từ hai nơi; tính lại |
| 11 | 3 file test | Đối chiếu mỗi test với L1–L4 |
| 12 | `load/survey-burst.js` | Kịch bản bắn tải |

## 5. Phá thử: sửa một chỗ, đoán test nào đỏ

| Sửa | Test đỏ |
|---|---|
| `ResponseService#saveAnswer`: bỏ điều kiện `orOperator(... seq ...)` | `autosave_outOfOrderRequests_keepTheLatestAnswer` |
| `ResponseService#start`: luôn gọi `counter.started` (bỏ kiểm tra `getUpsertedId`) | `manyConcurrentStarts_...` (đếm 20 thay vì 1) |
| `ResponseService#submit`: bỏ nhánh `status == SUBMITTED` và bỏ điều kiện `IN_PROGRESS` | `submit_twice_...` (đếm 2) |
| `SurveyCache#writeToRedis`: không cache `__NOT_FOUND__` | `unknownSurvey_isCachedAsNotFound_...` |
| `SurveyAdminService#open`: bỏ `cache.warmUp` | `openSurvey_isServedFromCache_...` (khảo sát chưa nằm sẵn trong cache, xóa khỏi DB là 404) |
| `StatsService#get`: chỉ đọc Redis | `whenRedisLosesTheCounters_...` |
