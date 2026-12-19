# Sơ đồ các luồng

Vẽ bằng Mermaid: GitHub tự hiển thị thành hình. Mỗi sơ đồ ghi tên class/hàm để đối chiếu với code; đọc kèm
`docs/HUONG-DAN.md`.

1. [Tổng quan](#1-tổng-quan)
2. [Đọc form](#2-đọc-form-đọc-nhiều)
3. [Mở và đóng khảo sát](#3-mở-và-đóng-khảo-sát)
4. [Bắt đầu làm](#4-bắt-đầu-làm)
5. [Lưu một câu](#5-lưu-một-câu-ghi-nhiều)
6. [Consumer gom lô](#6-consumer-gom-lô-ghi-mongodb)
7. [Nộp bài](#7-nộp-bài)
8. [Hết giờ và nộp hộ](#8-hết-giờ-và-nộp-hộ)
9. [Trạng thái](#9-trạng-thái)
10. [Lớp bảo vệ trên một request](#10-lớp-bảo-vệ-trên-một-request)

## 1. Tổng quan

```mermaid
flowchart LR
    U[Người làm bài] -->|request| P[LoadSheddingFilter<br/>RateLimitFilter]
    A[Admin] -->|tạo, sửa, mở, đóng| ADM[SurveyAdminService]

    P -->|GET /surveys/id| SC[SurveyCache]
    P -->|start, save, submit| RS[ResponseService]

    SC --> CAF[(Caffeine<br/>trong JVM, 5s)]
    SC -->|Caffeine trượt| RSV[(Redis<br/>survey:id)]
    SC -->|Redis không có| MS[(MongoDB<br/>surveys)]

    ADM -->|ghi| MS
    ADM -->|SET lúc mở, DEL lúc đóng| RSV

    RS -->|đọc định nghĩa| SC
    RS -->|Lua SAVE| DR[(Redis<br/>draft:id)]
    RS -->|XADD trong cùng script| ST[(Redis<br/>answers:stream)]
    ST --> CON[AnswerStreamConsumer]
    CON -->|bulkWrite 500 câu| MR[(MongoDB<br/>responses)]
    RS -->|submit: 1 findAndModify<br/>câu còn thiếu + SUBMITTED| MR

    AS[AutoSubmitter<br/>10s/lần] -->|bài quá hạn + grace| RS
```

## 2. Đọc form (đọc nhiều)

`SurveyController#get` → `SurveyCache#get` → `LocalCache#get`.

```mermaid
sequenceDiagram
    autonumber
    participant C as Client (hàng nghìn người)
    participant SC as SurveyCache
    participant L as Caffeine (LocalCache)
    participant R as Redis survey:id
    participant M as MongoDB

    C->>SC: GET /surveys/id
    SC->>L: get(id)
    alt Trúng cache (gần như mọi request)
        L-->>SC: Survey
    else Trượt: chỉ MỘT lần tải cho mọi request cùng key
        L->>R: GET survey:id
        alt Redis có
            R-->>L: JSON
        else Redis không có hoặc lỗi
            L->>M: findById(id)
            M-->>L: Survey hoặc rỗng
            Note over L,M: KHÔNG ghi lại Redis: chỉ admin ghi
        end
        Note over L: Cache cả kết quả rỗng (chống penetration).<br/>Không cache lỗi.
        L-->>SC: Survey hoặc rỗng
    end
    SC-->>C: 200 hoặc 404
```

## 3. Mở và đóng khảo sát

`SurveyAdminService#open`, `#close`; `SurveyCache#publish`, `#unpublish`.

```mermaid
sequenceDiagram
    autonumber
    participant A as Admin
    participant S as SurveyAdminService
    participant M as MongoDB
    participant R as Redis
    participant L as Caffeine (instance này)

    A->>S: POST /admin/surveys/id/open {closesAt?}
    S->>S: closesAt mặc định = bây giờ + 24h<br/>phải sau bây giờ, không quá 30 ngày (400)
    S->>M: findAndModify(_id, status = DRAFT)<br/>set status OPEN, closesAt
    alt Không còn DRAFT
        M-->>S: rỗng
        S-->>A: 409 (hoặc 404)
    else Đã mở
        M-->>S: Survey
        S->>R: SET survey:id JSON, TTL = tới closesAt + 1 ngày
        S->>L: evict rồi warmUp
        S-->>A: 200
        Note over S,R: Từ đây cả khảo sát BẤT BIẾN.<br/>Hết closesAt thì tự đóng theo đồng hồ, không ghi gì.
    end

    A->>S: POST /admin/surveys/id/close (khẩn cấp)
    S->>M: findAndModify(_id, status = OPEN)<br/>set CLOSED, closesAt = min(closesAt, bây giờ)
    S->>M: updateMulti responses IN_PROGRESS<br/>deadline = bây giờ
    S->>R: DEL survey:id
    S->>L: evict
    S-->>A: 200
    Note over L: Instance khác thấy sau tối đa 5 giây (TTL Caffeine)
```

## 4. Bắt đầu làm

`ResponseService#start`.

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant RS as ResponseService
    participant SC as SurveyCache
    participant M as MongoDB
    participant D as Redis draft:id

    C->>RS: POST /surveys/id/responses
    RS->>SC: get(surveyId)
    RS->>RS: isOpenAt(bây giờ)? không thì 409
    RS->>M: upsert _id = surveyId:userId<br/>$setOnInsert status, startedAt,<br/>deadline = min(bây giờ + timeLimit, closesAt)
    Note over RS,M: Gọi lại bao nhiêu lần cũng một document,<br/>deadline chỉ ghi lần đầu
    RS->>M: findById
    RS->>D: REHYDRATE nếu chưa có<br/>(_status, _deadline, các câu đã lưu)
    RS->>D: đọc bản nháp, gộp với MongoDB
    RS-->>C: bài làm + deadline (giao diện đếm ngược)
```

## 5. Lưu một câu (ghi nhiều)

`ResponseService#saveAnswer` → `#saveToDraft` → `AnswerDraft#save` (script Lua `SAVE`).

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant RS as ResponseService
    participant SC as SurveyCache
    participant D as Redis (1 script Lua)
    participant M as MongoDB

    C->>RS: PUT .../answers/qid {value, seq}
    RS->>SC: get(surveyId): câu hỏi, lựa chọn hợp lệ
    RS->>RS: AnswerValidator (sai thì 400)
    RS->>D: EVAL SAVE(draft, stream, qid, seq, value,<br/>cutoff = bây giờ - grace)
    Note over D: Nguyên khối, không request nào chen vào:<br/>1. có bản nháp?<br/>2. _status = IN_PROGRESS?<br/>3. _deadline >= cutoff?<br/>4. seq mới > seq trong a:qid?<br/>5. HSET a:qid = seq|thời điểm|giá trị + XADD answers:stream
    alt 0: đã lưu
        D-->>RS: 0
        RS-->>C: 200 saved = true
    else Số dương: request cũ đến muộn
        D-->>RS: seq đang lưu
        RS-->>C: 200 saved = false
    else -1: không có bản nháp
        RS->>M: findById
        alt Đã nộp
            RS-->>C: 409 (không dựng lại bản nháp)
        else Còn làm
            RS->>D: REHYDRATE rồi chạy lại SAVE
        end
    else -2: đã nộp
        RS-->>C: 409
    else -3: quá hạn nộp + grace
        RS-->>C: 409 Đã hết giờ
    else Redis lỗi
        RS->>M: updateFirst có điều kiện<br/>(IN_PROGRESS, deadline, seq)
        RS-->>C: 200 (chậm hơn nhưng không mất)
    end
```

Chế độ `direct`: bỏ Redis, mỗi lần lưu là một `updateFirst` có điều kiện trên MongoDB (`AnswerWrites#applyOne`).

## 6. Consumer gom lô ghi MongoDB

`AnswerStreamConsumer#pollOnce`, `#process`, `#reclaim`; `AnswerWrites#applyAll`.

```mermaid
sequenceDiagram
    autonumber
    participant ST as Redis answers:stream
    participant CO as AnswerStreamConsumer
    participant W as AnswerWrites
    participant M as MongoDB
    participant DL as answers:dead

    loop Liên tục (stream trống thì nghỉ 50ms)
        CO->>ST: XREADGROUP answer-writers, tối đa 500 bản ghi
        ST-->>CO: bản ghi
        CO->>W: applyAll(các câu)
        W->>W: mỗi câu của mỗi người giữ seq lớn nhất
        W->>M: bulkWrite UNORDERED<br/>mỗi lệnh: IN_PROGRESS và seq mới hơn
        Note over W,M: Điều kiện seq làm lệnh GIAO HOÁN:<br/>thứ tự nào cũng đúng, ghi lại cũng đúng
        M-->>CO: xong
        CO->>ST: XACK + XDEL (SAU khi ghi)
    end

    loop 10 giây một lần: reclaim
        CO->>ST: XPENDING: bản ghi treo quá 30 giây<br/>(consumer chết, ghi lỗi)
        CO->>ST: XCLAIM về instance này
        alt Giao quá 10 lần hoặc bản ghi hỏng
            CO->>DL: XADD answers:dead
            CO->>ST: XACK
        else Còn thử được
            CO->>W: applyAll
            CO->>ST: XACK
        end
    end
```

## 7. Nộp bài

`ResponseService#submit` → `#submitAnswers` → `#finish`; `AnswerWrites#newerThan`, `#submit`.

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant RS as ResponseService
    participant D as Redis draft:id
    participant M as MongoDB

    C->>RS: POST .../submit {answers: CẢ danh sách}
    RS->>RS: kiểm tra bản sao như autosave (sai thì 400, bài không bị khóa)
    RS->>D: FREEZE: _status = SUBMITTING (từ đây lưu câu bị 409)
    alt Không có bản nháp
        RS->>M: findById
        alt Đã nộp hoặc chưa bắt đầu
            RS-->>C: 200 kết quả cũ / 404
        else Còn IN_PROGRESS
            RS->>D: REHYDRATE rồi FREEZE
        end
    end
    par Đọc MỘT lần
        RS->>M: findById (document hiện tại)
    and
        RS->>D: HGETALL (câu có thể chưa xuống MongoDB)
    end
    RS->>RS: so TRONG BỘ NHỚ: câu trong bản nháp hoặc bản sao<br/>có seq lớn hơn MongoDB (bản sao chỉ tính khi chưa quá deadline + grace)<br/>bình thường: 0 câu
    RS->>RS: còn trong giờ thì đủ câu bắt buộc? (thiếu thì 400)
    RS->>M: MỘT findAndModify: $set câu còn thiếu + SUBMITTED<br/>điều kiện IN_PROGRESS và seq của từng câu được ghi
    alt Không khớp (consumer vừa ghi chen vào)
        RS->>M: đọc lại, tính lại (tối đa 3 lần, rồi 503)
    end
    RS->>D: DEL bản nháp (giải phóng bộ nhớ)
    RS-->>C: 200 SUBMITTED
    Note over RS,D: Lỗi ở bất kỳ bước nào: UNFREEZE để sửa tiếp.<br/>Khóa TRƯỚC, xóa SAU: xóa trước thì một lần lưu chen vào<br/>sẽ dựng lại bản nháp IN_PROGRESS và bị mất.
```

Mỗi lần nộp: 2 lệnh Redis + 1 lần đọc + **1 lần ghi** MongoDB, dù client gửi cả danh sách câu trả lời. Job nộp hộ đi
đúng luồng này, không có bản sao: câu còn trong hàng đợi được lấy từ bản nháp.

## 8. Hết giờ và nộp hộ

`Survey#deadlineFor`, `AutoSubmitter#submitExpired`, `ResponseService#autoSubmit`.

```mermaid
flowchart LR
    S([startedAt]) -->|làm bài| DL([deadline =<br/>min startedAt + timeLimit, closesAt])
    DL -->|grace 30s:<br/>vẫn nhận lưu câu và bản sao| G([deadline + grace])
    G -->|sau mốc này| X[lưu câu: 409<br/>bản sao: bỏ qua<br/>nộp: không đòi câu bắt buộc]
    G -->|chưa ai nộp| AS[AutoSubmitter nộp hộ]
```

```mermaid
sequenceDiagram
    autonumber
    participant J as AutoSubmitter (mọi instance)
    participant M as MongoDB
    participant RS as ResponseService

    loop 10 giây một lần
        J->>M: find status = IN_PROGRESS, deadline < bây giờ - grace<br/>sắp theo deadline, tối đa 500 (index status_deadline)
        M-->>J: các bài bỏ dở
        par Tối đa 8 bài song song
            J->>RS: autoSubmit(bài)
            RS->>RS: như nộp thường (sơ đồ 7), không có bản sao,<br/>không đòi câu bắt buộc
        end
        Note over J,RS: Hai instance nộp cùng một bài:<br/>điều kiện IN_PROGRESS để một bên thắng
    end
```

Đỉnh tải lúc hết giờ: cả ca nộp cùng lúc, nhưng server nhận tới `deadline + grace` nên tải trải ra 30 giây; quá tải thì
503 + `Retry-After`, client thử lại trong grace; `/submit` không bị rate limit.

## 9. Trạng thái

```mermaid
stateDiagram-v2
    direction LR
    state "Khảo sát" as SV {
        [*] --> DRAFT: tạo
        DRAFT --> DRAFT: sửa
        DRAFT --> OPEN: mở, đặt closesAt
        OPEN --> HetGio: tới closesAt (theo đồng hồ, không ghi)
        OPEN --> CLOSED: đóng tay
        HetGio: OPEN nhưng hết giờ
    }
```

```mermaid
stateDiagram-v2
    direction LR
    state "Bản nháp trên Redis (_status)" as D {
        [*] --> IN_PROGRESS: start / rehydrate (bài chưa nộp)
        IN_PROGRESS --> SUBMITTING: FREEZE khi nộp
        SUBMITTING --> IN_PROGRESS: UNFREEZE khi nộp lỗi
        SUBMITTING --> [*]: nộp xong, DEL
        IN_PROGRESS --> [*]: hết hạn lúc deadline + 10 phút
    }
```

Bài làm trên MongoDB chỉ có `IN_PROGRESS → SUBMITTED`, bằng một `findAndModify` có điều kiện. Bài đã nộp không bao giờ
được dựng lại bản nháp.

## 10. Lớp bảo vệ trên một request

```mermaid
flowchart TD
    R[request] --> LS{LoadSheddingFilter<br/>đang xử lý > max-in-flight?}
    LS -->|có| E503[503 + Retry-After: 1]
    LS -->|không| RL{RateLimitFilter<br/>POST/PUT /surveys/..., trừ /submit,<br/>có X-User-Id?}
    RL -->|không áp dụng| H[handler]
    RL -->|có| TB{Lua token bucket<br/>còn token?}
    TB -->|còn| H
    TB -->|hết| E429[429 + Retry-After]
    TB -->|Redis lỗi hoặc chậm quá 50ms| H
    H -->|quá request-timeout 3s| E503b[503]
    H --> OK[trả lời]
```

Lớp rẻ chặn trước: đếm trong JVM, rồi mới tốn một lệnh Redis.
