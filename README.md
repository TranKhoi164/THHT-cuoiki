# Chủ đề 07 – Tích hợp theo mô hình Message Queue và Publish/Subscribe

Academic phát sự kiện `student.enrolled` qua RabbitMQ. Có hai kịch bản độc lập:

- **(i) Work Queue:** 1 queue `finance.enrollment.tasks`, nhiều Finance Worker chia tải.
- **(ii) Publish/Subscribe:** exchange `academic.events` (topic) gửi bản sao tới Finance, Notification và Analytics. Mỗi bên có queue riêng. Audit được thêm sau mà không sửa publisher.

Mọi dữ liệu đều là **dữ liệu giả lập** sinh bằng Faker.

## 1. Cài đặt

Yêu cầu: **Docker Desktop**, **Node.js 22+**.

```bash
npm install
cp .env.example .env          # Windows PowerShell: Copy-Item .env.example .env
docker compose up -d          # RabbitMQ 4.1 + giao diện quản lý
npm run gen-data              # sinh data/students.csv (100 sinh viên giả lập, seed cố định)
npm run typecheck             # kiểm tra kiểu TypeScript
```

Giao diện RabbitMQ: <http://localhost:15672>, tài khoản `thht` / `thht123` (đổi trong `.env`).

Nếu RabbitMQ chạy trên máy khác (VM hoặc LAN), sửa `RABBITMQ_HOST` trong `.env`.

## 2. Trước mỗi lần demo

```bash
npm run reset     # xoá queue/exchange trên broker, xoá logs/ và state/
npm run setup     # tạo exchange, queue, DLQ, binding
```

Mỗi lệnh dưới đây chạy ở **một cửa sổ terminal riêng**. Dừng consumer bằng `Ctrl+C`.

## 3. Kịch bản (i) – Work Queue

```bash
npm run worker -- --id W1
npm run worker -- --id W2
npm run worker -- --id W3
npm run publish -- --mode workqueue --count 30
npm run verify1                                   # kiểm chứng sau khi worker xử lý xong
```

| TC | Lệnh khác so với trên | Kết quả mong đợi |
|---|---|---|
| TC1 Chia tải | (như trên) | Mỗi worker khoảng 10 message, mỗi event được xử lý đúng 1 lần |
| TC2 Worker chết trước khi xử lý | W1: `--crash-after 3 --crash-stage before`; publish `--count 20` | Message thứ 3 của W1 được giao lại cho W2/W3 (`redelivered`) |
| TC2b Worker chết sau xử lý, trước ack | W1: `--crash-after 3 --crash-stage after`; publish `--count 20` | Bản giao lại bị ghi `DUPLICATE`, học phí không bị tính 2 lần |
| TC3 Message hỏng | publish `--count 20 --bad 2` | 2 `REJECTED`, `finance.dlq` có 2 message |
| TC4 Thêm worker khi đang chạy | Chỉ bật W1, publish `--count 50 --delay 0`, sau ~5 giây bật W2, W3 | W2, W3 nhận việc ngay, queue rút nhanh hơn (xem biểu đồ trên UI) |
| TC9 Broker sập | 1 worker; publish `--count 30 --delay 500`; giữa chừng `docker compose stop rabbitmq`, rồi `docker compose start rabbitmq` | Publisher ghi `PUBLISH_RETRY`, kết nối lại và gửi tiếp; worker báo mất kết nối; chạy lại worker thì xử lý đủ 30 |

## 4. Kịch bản (ii) – Publish/Subscribe

```bash
npm run sub:finance
npm run sub:notification
npm run sub:analytics
npm run publish -- --mode pubsub --count 10
npm run verify2
```

| TC | Lệnh khác so với trên | Kết quả mong đợi |
|---|---|---|
| TC5 Fan-out | (như trên) | Cả 3 subscriber nhận đủ 10 event, cùng `event_id` |
| TC6 Subscriber offline | Bật 3 subscriber → `Ctrl+C` Notification → publish → bật lại Notification | Lúc tắt: `q.notification...` giữ 10 tin; bật lại: nhận bù đủ 10 |
| TC7 Thêm subscriber Audit | `npm run hash:check`, thêm `npm run sub:audit`, rồi publish | Audit nhận đủ 10; hash publisher không đổi |
| TC8 Một subscriber lỗi | `npm run sub:analytics -- --fail-on SV0003` | Analytics `FAILED` 1 event → DLQ riêng; Finance/Notification vẫn đủ 10 |

**Chứng minh không sửa publisher (TC7).** Lúc đóng băng publisher, chạy `npm run hash:save` và commit. Sau khi thêm Audit, chạy `npm run hash:check` (phải in `KHÔNG ĐỔI`) và `git diff <commit-đóng-băng> -- src/publisher/` (phải rỗng).

## 5. Cấu trúc mã nguồn

```
src/common/                 dùng chung: config (tên queue/exchange), kết nối có retry,
                            topology (khai báo queue + DLQ), logger JSON lines, schema zod
src/publisher/              academic-publisher.ts (--mode workqueue|pubsub --count --bad --delay)
src/scenario1-workqueue/    finance-worker.ts, verify-scenario1.ts
src/scenario2-pubsub/       base-subscriber.ts + finance/notification/analytics/audit, verify-scenario2.ts
src/scripts/                setup, reset, hash-publisher
src/data/                   generate-students.ts
data/students.csv           dữ liệu giả lập
logs/                       nhật ký nhận tin, mỗi tiến trình 1 file JSON lines
state/                      "cơ sở dữ liệu" giả lập: sổ học phí, thống kê, audit trail
evidence/                   bằng chứng kiểm thử
```

## 6. Nhật ký

Mỗi dòng log là 1 JSON, ví dụ:

```json
{"ts":"2026-12-05T04:49:51.120Z","consumer":"finance-worker","instance":"W2","status":"ACK","queue":"finance.enrollment.tasks","event_id":"8f1c2e5a-...","redelivered":false,"detail":"SV0001 học phí=1.650.000đ"}
```

Các trạng thái: `PUBLISHED`, `UNROUTABLE`, `PUBLISH_RETRY`, `STARTED`, `RECEIVED`, `ACK`, `DUPLICATE`, `REJECTED`, `FAILED`, `CRASH`. Ý nghĩa từng trạng thái xem [plan.md](plan.md) mục 3.
