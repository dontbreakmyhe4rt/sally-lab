// Bắn tải mô phỏng đầu đợt khảo sát: rất nhiều người mở form gần như cùng lúc rồi trả lời từng câu.
//
// Chạy (cần k6: https://k6.io):
//   1. Tạo và mở khảo sát bằng http/requests.http (bước 1, 2), lấy surveyId.
//   2. k6 run -e BASE=http://localhost:8080 -e SURVEY=<surveyId> load/survey-burst.js
//
// Đọc kết quả: http_req_duration p(95), p(99) theo từng tag "name"; http_req_failed phải gần 0.
// Thử bỏ cache (đặt sally.cache.specs.surveys.ttl rất nhỏ, ví dụ 1ms) để thấy p99 của GET /surveys/{id} và tải MongoDB tăng thế nào.
// So sánh gom ghi: chạy với sally.autosave.mode=direct rồi =buffered, xem p99 của save-answer và số thao tác ghi của
// MongoDB (mongostat, cột insert/update) ở hai lần chạy.
// Khảo sát có quà (rewardQuota): mọi người bấm nhận quà ngay sau khi nộp; xem p99 của claim-reward khi đã hết suất.
// 429 (rate limit) và 503 (quá tải) là hệ thống TỰ BẢO VỆ, được đếm riêng, không tính là lỗi.
import http from 'k6/http';
import { check, sleep } from 'k6';
import { Counter } from 'k6/metrics';

const rateLimited = new Counter('rate_limited_429');
const shed = new Counter('shed_503');

// 429 và 503 là phản hồi CHỦ ĐỘNG của hệ thống, không phải lỗi.
http.setResponseCallback(http.expectedStatuses({ min: 200, max: 399 }, 429, 503));

function track(res) {
  if (res.status === 429) rateLimited.add(1);
  if (res.status === 503) shed.add(1);
  return res;
}

const BASE = __ENV.BASE || 'http://localhost:8080';
const SURVEY = __ENV.SURVEY;

export const options = {
  scenarios: {
    burst: {
      executor: 'ramping-arrival-rate',
      startRate: 10,
      timeUnit: '1s',
      preAllocatedVUs: 200,
      maxVUs: 2000,
      stages: [
        { target: 500, duration: '30s' },  // email thông báo vừa gửi: số người mở form tăng vọt
        { target: 500, duration: '1m' },
        { target: 50, duration: '30s' },
      ],
    },
  },
  thresholds: {
    'http_req_failed': ['rate<0.01'],
    'http_req_duration{name:get-survey}': ['p(99)<200'],
    'http_req_duration{name:save-answer}': ['p(99)<300'],
    'http_req_duration{name:claim-reward}': ['p(99)<200'],
  },
};

export default function () {
  const user = `load-${__VU}-${__ITER}`;
  const headers = { 'X-User-Id': user, 'Content-Type': 'application/json' };

  const survey = track(http.get(`${BASE}/surveys/${SURVEY}`, { headers, tags: { name: 'get-survey' } }));
  check(survey, { 'mở form OK': (r) => r.status === 200 });
  if (survey.status !== 200) return;

  http.post(`${BASE}/surveys/${SURVEY}/responses`, null, { headers, tags: { name: 'start' } });

  // Trả lời từng câu như người thật: mỗi câu một request, có lúc đổi ý (seq tăng).
  // Client giữ bản sao mọi câu trả lời (như trình duyệt giữ trên màn hình) để gửi kèm khi nộp.
  const copy = {};
  for (const q of survey.json('questions')) {
    let value;
    if (q.type === 'SINGLE_CHOICE') value = q.options[Math.floor(Math.random() * q.options.length)];
    else if (q.type === 'MULTI_CHOICE') value = [q.options[0]];
    else if (q.type === 'RATING') value = 1 + Math.floor(Math.random() * 5);
    else value = 'Góp ý của ' + user;

    const res = track(http.put(`${BASE}/surveys/${SURVEY}/responses/answers/${q.id}`,
      JSON.stringify({ value, seq: 1 }), { headers, tags: { name: 'save-answer' } }));
    copy[q.id] = { value, seq: 1 };   // kể cả khi bị 429: lúc nộp server sẽ bổ sung
    check(res, { 'lưu câu OK hoặc bị giới hạn': (r) => r.status === 200 || r.status === 429 });
    sleep(Math.random() * 2);   // thời gian người dùng đọc câu tiếp theo
  }

  const submitted = track(http.post(`${BASE}/surveys/${SURVEY}/responses/submit`,
    JSON.stringify({ answers: copy }), { headers, tags: { name: 'submit' } }));

  // Khảo sát có quà: bấm nhận ngay sau khi nộp. Không có quà thì API trả 404, bỏ qua.
  if (submitted.status === 200) {
    track(http.post(`${BASE}/surveys/${SURVEY}/reward`, null, { headers, tags: { name: 'claim-reward' },
      responseCallback: http.expectedStatuses(200, 404, 429, 503) }));
  }
}
