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
    RS -->|save: XADD, kèm at| ST[(Redis<br/>answers:stream)]
    RS -->|submit: XRANGE, chờ hàng đợi| ST
    ST --> CON[AnswerStreamConsumer]
    CON -->|bulkWrite 500 câu| MR[(MongoDB<br/>responses)]
    RS -->|start, đọc lại bài, submit: 1 findAndModify<br/>câu còn thiếu + SUBMITTED| MR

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

    C->>RS: POST /surveys/id/responses
    RS->>SC: get(surveyId)
    RS->>RS: isOpenAt(bây giờ)? không thì 409
    RS->>M: upsert _id = surveyId:userId<br/>$setOnInsert status, startedAt,<br/>deadline = min(bây giờ + timeLimit, closesAt)
    Note over RS,M: Gọi lại bao nhiêu lần cũng một document,<br/>deadline chỉ ghi lần đầu
    RS->>M: findById
    RS-->>C: bài làm + deadline (giao diện đếm ngược)
```

Chỉ MongoDB, không có gì trên Redis theo từng bài làm. Tải lại trang (`GET .../responses`) cũng chỉ đọc MongoDB; câu
vừa lưu vài chục mili giây trước có thể chưa có, client tự gộp với các câu nó đang giữ.

## 5. Lưu một câu (ghi nhiều)

`ResponseService#saveAnswer` → `#enqueue` → `AnswerQueue#enqueue`.

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant RS as ResponseService
    participant SC as SurveyCache
    participant ST as Redis answers:stream
    participant M as MongoDB

    C->>RS: PUT .../answers/qid {value, seq}
    RS->>SC: get(surveyId): câu hỏi, lựa chọn hợp lệ
    RS->>RS: AnswerValidator (sai thì 400)
    RS->>RS: at = giờ server lúc nhận
    alt Bình thường
        RS->>ST: XADD rid, qid, seq, v, t = at
        RS-->>C: 200 saved = true ("đã nhận")
        Note over RS,ST: Không đọc gì, không kiểm tra seq hay trạng thái ở đây.<br/>Mọi kiểm tra nằm trong câu update của consumer (sơ đồ 6).
    else Redis lỗi
        RS->>M: updateFirst có điều kiện<br/>(IN_PROGRESS, deadline > at - grace, seq)
        RS-->>C: 200 (chậm hơn nhưng không mất)
    end
```

Chế độ `direct`: bỏ Redis, mỗi lần lưu là một `updateFirst` với cùng điều kiện (`AnswerWrites#applyOne`), nên trả lời
chính xác ngay: `saved = false` cho request cũ, 409 khi đã nộp, hết giờ hay chưa bắt đầu.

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
        W->>M: bulkWrite UNORDERED<br/>mỗi lệnh: IN_PROGRESS, deadline > t - grace, seq mới hơn
        Note over W,M: Điều kiện seq làm lệnh GIAO HOÁN: thứ tự nào cũng đúng, ghi lại cũng đúng.<br/>So hạn nộp với t (lúc nhận), không với lúc ghi: consumer chậm cũng không sai.<br/>Request lạc (cũ hơn, sau khi nộp, sau giờ) khớp 0 document: bị bỏ.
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

`ResponseService#submit` → `AnswerQueue#awaitWrittenUpTo` → `#finish`; `AnswerWrites#newerThan`, `#submit`.

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant RS as ResponseService
    participant ST as Redis answers:stream
    participant M as MongoDB

    C->>RS: POST .../submit {answers: CẢ danh sách}
    RS->>RS: kiểm tra bản sao như autosave (sai thì 400)
    loop Tới khi rỗng, mỗi 50ms, tối đa 2 giây (quá thì 503)
        RS->>ST: XRANGE answers:stream - now COUNT 1
        Note over RS,ST: ID của stream = mili giây Redis nhận.<br/>Consumer xóa bản ghi khi đã ghi xong.<br/>Rỗng = mọi câu nhận trước lúc nộp đã ở MongoDB.<br/>Bình thường rỗng ngay lần đầu. Redis lỗi thì bỏ qua bước này.
    end
    RS->>M: findById (đọc MỘT lần)
    RS->>RS: so TRONG BỘ NHỚ: câu trong bản sao có seq lớn hơn MongoDB<br/>(chỉ tính khi chưa quá deadline + grace)<br/>bình thường: 0 câu
    RS->>RS: còn trong giờ thì đủ câu bắt buộc? (thiếu thì 400)
    RS->>M: MỘT findAndModify: $set câu còn thiếu + SUBMITTED<br/>điều kiện IN_PROGRESS và seq của từng câu được ghi
    alt Không khớp (consumer vừa ghi chen vào)
        RS->>M: đọc lại, tính lại (tối đa 3 lần, rồi 503)
    end
    RS-->>C: 200 SUBMITTED
    Note over RS,M: Câu đến SAU lúc nộp: consumer ghi với điều kiện IN_PROGRESS, khớp 0 document.
```

Mỗi lần nộp: 1 lệnh Redis + 1 lần đọc + **1 lần ghi** MongoDB, dù client gửi cả danh sách câu trả lời.

## 8. Hết giờ và nộp hộ

`Survey#deadlineFor`, `AutoSubmitter#submitExpired`, `ResponseService#autoSubmit`.

```mermaid
flowchart LR
    S([startedAt]) -->|làm bài| DL([deadline =<br/>min startedAt + timeLimit, closesAt])
    DL -->|grace 30s:<br/>vẫn nhận lưu câu và bản sao| G([deadline + grace])
    G -->|sau mốc này| X[câu nhận sau mốc: không được ghi<br/>bản sao: bỏ qua<br/>nộp: không đòi câu bắt buộc]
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
            RS->>RS: stream còn bản ghi ID ≤ deadline + grace?<br/>còn thì bỏ qua, lượt sau thử lại (không chờ trong job)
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

Bài làm trên MongoDB chỉ có `IN_PROGRESS → SUBMITTED`, bằng một `findAndModify` có điều kiện. Không có trạng thái
nào khác của bài làm trên Redis: stream chỉ chứa các câu đang chờ ghi.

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
