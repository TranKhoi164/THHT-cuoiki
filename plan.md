# Kế hoạch thực hiện – Chủ đề 07: Tích hợp theo mô hình Message Queue và Publish/Subscribe

## 1. Tóm tắt yêu cầu đề bài

| Yêu cầu | Cách đáp ứng |
|---|---|
| Academic phát sự kiện `student.enrolled` | `academic-publisher.ts` sinh sự kiện từ dữ liệu giả lập, mỗi sự kiện có `event_id` (UUID) |
| Kịch bản (i): 1 queue, nhiều Finance Worker chia tải | Queue `finance.enrollment.tasks`, 3 worker, `prefetch(1)`, ack thủ công |
| Kịch bản (ii): Pub/Sub tới Finance, Notification, Analytics | Exchange `academic.events` (type `topic`), mỗi subscriber có queue riêng bind `student.enrolled` |
| Thể hiện ID sự kiện và nhật ký nhận tin | Log JSON lines, mỗi tiến trình một file trong `logs/` (định dạng ở mục 3) |
| Chứng minh 1 message trong queue chỉ được 1 worker xử lý (khi thành công) | `verify-scenario1.ts` đối chiếu log: mỗi `event_id` hợp lệ có đúng 1 dòng `status=ACK` |
| Chứng minh mỗi subscriber nhận đủ bản sao | `verify-scenario2.ts`: ma trận `event_id × subscriber` |
| Thêm subscriber mà không sửa mã publisher | Thêm `audit-sub.ts`, tự tạo queue + binding mới; chứng minh bằng SHA256 + `git diff` file publisher không đổi |
| Ít nhất 1 tình huống lỗi | Worker crash trước ack → redelivery; crash sau xử lý → idempotency; message hỏng → DLQ; subscriber offline → nhận bù; 1 subscriber lỗi không ảnh hưởng subscriber khác; broker sập → publisher retry |
| Dữ liệu giả lập | `data/students.csv` sinh bằng Faker, seed cố định (không dùng dữ liệu thật) |

## 2. Công nghệ

- **RabbitMQ 4.1 (image `rabbitmq:4.1-management`, ghim phiên bản)** chạy bằng Docker Compose – UI tại `http://localhost:15672`. Nếu máy không chạy được Docker: cài trên VM VMware.
- **Node.js 22 LTS + TypeScript** (chạy bằng `tsx`) + `amqplib` (`@types/amqplib`), `@faker-js/faker`, `dotenv`, `zod` (kiểm tra message lúc chạy). Tham số dòng lệnh dùng `node:util parseArgs`, không cần thư viện thêm.
- **Lưu trữ giả lập: file JSON/JSONL trong `state/`** (công nợ Finance, thống kê Analytics, danh sách `event_id` đã xử lý). MySQL chỉ làm nếu dư thời gian.
- **Postman/curl (tùy chọn)**: gọi RabbitMQ Management HTTP API để chụp trạng thái queue làm bằng chứng.
- **git**: khởi tạo repo ngay ngày 1 (cần cho bằng chứng "không sửa publisher").

## 3. Kiến trúc

```
                         Kịch bản (i) – Work Queue (Competing Consumers)
 ┌──────────────┐   default exchange        ┌─────────────────────────────┐   ┌─ Finance Worker W1
 │  Academic    │ ────────────────────────▶ │ finance.enrollment.tasks    │ ──┼─ Finance Worker W2
 │  Publisher   │                           │ (durable, DLX finance.dlx)  │   └─ Finance Worker W3
 └──────────────┘                           └──────────────┬──────────────┘
                                                           │ nack(requeue=false)
                                                           ▼
                                              finance.dlx ─▶ finance.dlq

                         Kịch bản (ii) – Publish/Subscribe
 ┌──────────────┐   routing key            ┌──────────────────┐   ┌─ q.finance.student-enrolled      → Finance Subscriber
 │  Academic    │   student.enrolled  ───▶ │ academic.events  │ ──┼─ q.notification.student-enrolled → Notification Subscriber
 │  Publisher   │                          │ (topic exchange) │   ├─ q.analytics.student-enrolled    → Analytics Subscriber
 └──────────────┘                          └──────────────────┘   └─ q.audit.student-enrolled        → Audit Subscriber (bổ sung sau, bind `student.*`)

 Mỗi queue subscriber có DLX `academic.dlx` → queue `<tên-queue>.dlq` riêng.
```

Nguyên tắc:
- **Subscriber tự khai báo queue và binding của mình** → publisher chỉ biết exchange + routing key, không biết có bao nhiêu subscriber.
- **Mọi khai báo queue đi qua một hàm chung trong `src/common/topology.ts`**. Khai báo cùng một queue với tham số khác nhau (vd. thiếu `x-dead-letter-exchange`) sẽ bị RabbitMQ từ chối (`PRECONDITION_FAILED`).
- **`npm run setup` tạo sẵn topology** (exchange, work queue + DLQ, 3 queue subscriber + binding) trước mỗi lần demo. Topic exchange bỏ tin nếu chưa có queue nào bind, nên queue phải tồn tại trước khi publish. Audit **không** nằm trong `setup`: nó tự khai báo khi chạy lần đầu.
- Publisher pubsub gửi với `mandatory: true`: tin không tới được queue nào sẽ bị trả về và ghi log `UNROUTABLE`.

### Hợp đồng thông điệp (chốt ngày 1, cả nhóm dùng chung)

```json
{
  "event_id": "8f1c2e5a-....",
  "event_type": "student.enrolled",
  "occurred_at": "2026-11-25T09:00:00Z",
  "source": "academic",
  "data": {
    "student_id": "SV0001",
    "full_name": "Nguyễn Văn A",
    "course_id": "INT1434",
    "semester": "2026-1",
    "credits": 3
  }
}
```

Thuộc tính AMQP (`amqplib`): `{ messageId: event_id, contentType: 'application/json', persistent: true, timestamp }`.

### Định dạng log (JSON lines, chốt ngày 1)

Mỗi tiến trình ghi **một file riêng** `logs/<consumer>-<instance>.log` để các tiến trình không ghi chen nhau.

```json
{"ts":"2026-11-25T09:00:01.123Z","consumer":"finance-worker","instance":"W1","queue":"finance.enrollment.tasks","event_id":"8f1c...","status":"ACK","redelivered":false,"detail":"tuition=1500000"}
```

| `status` | Ý nghĩa |
|---|---|
| `PUBLISHED` / `UNROUTABLE` / `PUBLISH_RETRY` | Publisher: broker đã xác nhận / không có queue nhận / đang gửi lại sau lỗi kết nối |
| `STARTED` | Consumer bắt đầu nghe queue |
| `RECEIVED` | Nhận message |
| `ACK` | Xử lý thành công, đã ack |
| `DUPLICATE` | Bản giao lại của event đã xử lý → bỏ qua nghiệp vụ, vẫn ack |
| `REJECTED` | Message không hợp lệ → `nack(requeue=false)` → DLQ |
| `FAILED` | Lỗi khi xử lý → `nack(requeue=false)` → DLQ |
| `CRASH` | Worker cố ý thoát (test redelivery) |

### Cấu trúc thư mục

```
THHT-cuoiki/
├── docker-compose.yml
├── .env.example
├── package.json, tsconfig.json
├── src/
│   ├── common/            config.ts, connection.ts, topology.ts, logger.ts, schema.ts, students.ts, cli.ts
│   ├── data/generate-students.ts
│   ├── publisher/academic-publisher.ts      # --mode workqueue|pubsub --count N --bad N --delay ms
│   ├── scenario1-workqueue/finance-worker.ts, verify-scenario1.ts
│   ├── scenario2-pubsub/base-subscriber.ts, finance-sub.ts, notification-sub.ts,
│   │                    analytics-sub.ts, audit-sub.ts, verify-scenario2.ts
│   └── scripts/setup.ts, reset.ts, hash-publisher.ts
├── data/students.csv
├── logs/  state/          # sinh ra khi chạy, `npm run reset` xóa sạch
├── evidence/              # ảnh chụp, log mẫu, output verify
└── report/
```

Lệnh chạy là **npm scripts** (`npm run setup`, `npm run reset`, `npm run worker -- --id W1`...), chạy được trên Windows/Mac/Linux.

## 4. Phân công 3 người

### Người 1 – Hạ tầng, Publisher, dữ liệu giả lập, tích hợp (Leader)

1. `git init`, `docker-compose.yml` (RabbitMQ 4.1 management, volume, user/pass qua `.env`).
2. `src/common/`: hằng số tên exchange/queue (`config.ts`), kết nối có retry (`amqplib` không tự kết nối lại), `topology.ts`, logger JSON lines, schema `zod`.
3. `generate-students.ts` (`@faker-js/faker`, locale `vi`, seed cố định) → `data/students.csv` 100 bản ghi.
4. `academic-publisher.ts`:
   - `--mode workqueue`: gửi vào `finance.enrollment.tasks`.
   - `--mode pubsub`: publish lên `academic.events`, routing key `student.enrolled`, `mandatory: true`.
   - `--bad N`: chèn N message hỏng (thiếu `student_id`). Message hỏng **đi đường riêng, không qua validate**.
   - **Publisher confirms** (`createConfirmChannel()`), log mỗi `event_id` đã được broker xác nhận.
   - Mất kết nối giữa chừng → kết nối lại và gửi lại đúng event đang dở (cùng `event_id`).
5. `setup.ts`, `reset.ts`, `hash-publisher.ts`, README hướng dẫn cài đặt.
6. **Đóng băng publisher đầu ngày 7**: commit + `npm run hash:save` trước khi Người 3 viết Audit.
7. Tích hợp, review code 2 bạn còn lại, ghép báo cáo cuối.

**Báo cáo phụ trách:** Mô tả bài toán, kiến trúc tổng thể, luồng dữ liệu, hướng dẫn cài đặt/chạy lại.

### Người 2 – Kịch bản (i): Work Queue với nhiều Finance Worker

1. `finance-worker.ts --id W1`:
   - Khai báo queue qua `topology.ts` (DLX `finance.dlx` → `finance.dlq`).
   - `channel.prefetch(1)`, `consume(..., { noAck: false })`.
   - Xử lý giả lập: sleep ngẫu nhiên 0.5–2s, học phí = credits × đơn giá, ghi `state/finance-ledger.jsonl`. Log `RECEIVED` → `ACK`.
   - Message không hợp lệ → `channel.nack(msg, false, false)` → DLQ, log `REJECTED`.
   - `--crash-after K --crash-stage before|after`:
     - `before`: nhận message thứ K rồi thoát **trước khi xử lý** → test redelivery.
     - `after`: **xử lý xong** message thứ K rồi thoát **trước khi ack** → bản giao lại bị idempotency chặn (`DUPLICATE`).
   - Idempotency: sổ học phí `state/finance-ledger.jsonl` (append-only, dùng chung 3 worker) đồng thời là kho `event_id` đã xử lý.
   - Mất kết nối broker → báo rõ ràng rồi thoát; message chưa ack được giao lại khi chạy lại worker.
2. `verify-scenario1.ts`: bảng phân bố tải theo worker; mỗi event hợp lệ có đúng 1 `ACK`; event hỏng có `REJECTED` và không có `ACK`; danh sách event `redelivered`; số `DUPLICATE`; số message đang nằm trong `finance.dlq` (đọc trực tiếp từ broker).
3. Test case TC1–TC4.

**Báo cáo phụ trách:** Lý thuyết Message Queue, Competing Consumers, ack/prefetch/redelivery/DLQ, idempotency; kết quả kịch bản (i).

### Người 3 – Kịch bản (ii): Publish/Subscribe và subscriber bổ sung

1. `BaseSubscriber`: khai báo exchange + queue riêng (durable, có DLQ riêng) + binding qua `topology.ts`, ack thủ công, log. Lỗi xử lý → `nack(requeue=false)` (không requeue để tránh lặp vô hạn). Cờ `--fail-on <student_id>` để cố ý ném lỗi với 1 sinh viên (TC8).
2. Ba subscriber:
   - **Finance**: ghi công nợ học phí giả lập (`state/finance-sub-ledger.jsonl`).
   - **Notification**: "gửi email" giả lập (in console + log).
   - **Analytics**: cộng dồn số đăng ký theo môn/học kỳ (`state/analytics.json`).
3. **Audit subscriber**: bind `student.*`, viết **sau** khi publisher đã đóng băng; chứng minh bằng `npm run hash:check` + `git diff` publisher rỗng + ảnh binding mới trên UI.
4. `verify-scenario2.ts`: ma trận `event_id × subscriber`. Mỗi subscriber chỉ bị đòi các event phát **sau** lần `STARTED` đầu tiên của nó (Audit đăng ký muộn nên không bị tính các event cũ).
5. Test case TC5–TC8.

**Báo cáo phụ trách:** Lý thuyết Pub/Sub, Event-driven Integration, Message Channel, so sánh exchange fanout/direct/topic; kết quả kịch bản (ii).

### Việc chung cả nhóm
- Ngày 1: thống nhất hợp đồng message, tên exchange/queue, định dạng log (mục 3).
- Mỗi TC bắt đầu bằng `npm run reset && npm run setup` để log/queue sạch.
- Mỗi người tự chụp bằng chứng phần mình vào `evidence/` theo tên `TCx_mota.png`.
- Buổi tổng duyệt demo trước khi nộp.

## 5. Kịch bản kiểm thử

Mọi TC: bắt đầu bằng `npm run reset && npm run setup`.

| TC | Kịch bản | Bước | Kết quả mong đợi | Phụ trách |
|---|---|---|---|---|
| TC1 | (i) Chia tải | Chạy W1, W2, W3; publish 30 | Mỗi worker ~10; mỗi `event_id` ACK đúng 1 lần | Người 2 |
| TC2 | (i) Worker chết trước khi xử lý | W1 `--crash-after 3 --crash-stage before`, W2, W3; publish 20 | Message thứ 3 của W1 được giao lại cho W2/W3 (`redelivered=true`); đủ 20 ACK, không mất | Người 2 |
| TC2b | (i) Worker chết sau xử lý, trước ack | W1 `--crash-after 3 --crash-stage after`; publish 20 | Bản giao lại bị ghi `DUPLICATE`; học phí không bị ghi 2 lần; 20/20 event được xử lý đúng 1 lần (19 `ACK` + 1 `DUPLICATE`) | Người 2 |
| TC3 | (i) Message hỏng | 3 worker; publish `--count 20 --bad 2` (tổng 22) | 2 `REJECTED`, `finance.dlq` có 2 message; 20 event hợp lệ ACK bình thường | Người 2 |
| TC4 | (i) Thêm worker khi đang chạy | Chạy W1, publish 50; sau ~5s bật W2, W3 | W2, W3 bắt đầu nhận việc; queue rút nhanh hơn (ảnh biểu đồ UI) | Người 2 |
| TC5 | (ii) Fan-out | Bật 3 subscriber; publish 10 | Mỗi subscriber nhận đủ 10 event, cùng `event_id` | Người 3 |
| TC6 | (ii) Subscriber offline | Bật 3 subscriber → tắt Notification → publish 10 → bật lại Notification | Notification nhận bù đủ 10 (queue durable giữ tin) | Người 3 |
| TC7 | (ii) Thêm subscriber Audit | `hash:check` → bật Audit + 3 subscriber → publish 10 | Audit nhận 10 event; hash publisher không đổi | Người 3 |
| TC8 | (ii) 1 subscriber lỗi | Analytics `--fail-on SV0003`; publish 10 | Analytics `FAILED` 1 event → `q.analytics...dlq`; Finance/Notification vẫn nhận đủ 10 | Người 3 |
| TC9 | Hạ tầng | Publish 30 `--delay 500`, giữa chừng `docker compose stop rabbitmq` rồi `start` | Publisher log `PUBLISH_RETRY`, kết nối lại và gửi tiếp; không crash im lặng | Người 1 |

Bằng chứng cho mỗi TC: log terminal, output script verify, ảnh RabbitMQ UI (queues, bindings, message rates).

## 6. Tiến độ (2 tuần)

| Giai đoạn | Thời gian | Người 1 | Người 2 | Người 3 |
|---|---|---|---|---|
| G1 – Khởi động | Ngày 1–2 | git, Docker RabbitMQ, `common/`, chốt hợp đồng + log | Đọc tài liệu work queue, khung worker | Đọc tài liệu pub/sub, khung `BaseSubscriber` |
| G2 – Phát triển | Ngày 3–6 | Publisher (2 mode, confirms, `--bad`, retry), dữ liệu giả lập, setup/reset | Worker đầy đủ ack/prefetch/DLQ/crash/idempotency | 3 subscriber + lưu trữ + `--fail-on` |
| G3 – Kiểm thử | Ngày 7–9 | **Đầu ngày 7 đóng băng publisher**, TC9 | TC1–TC4 + `verify-scenario1.ts` | Audit subscriber, TC5–TC8 + `verify-scenario2.ts` |
| G4 – Báo cáo | Ngày 10–12 | Ghép báo cáo, README | Viết phần (i) + bằng chứng | Viết phần (ii) + bằng chứng |
| G5 – Tổng duyệt | Ngày 13–14 | Chạy lại demo từ đầu trên máy sạch, sửa lỗi, nộp | Hỗ trợ | Hỗ trợ |

**Mốc kiểm tra:** cuối ngày 2 (RabbitMQ chạy, gửi/nhận được 1 message), cuối ngày 6 (2 kịch bản chạy end-to-end), cuối ngày 9 (đủ bằng chứng TC1–TC9).

## 7. Dàn ý báo cáo

1. Giới thiệu bài toán và phạm vi.
2. Cơ sở lý thuyết: Message Queue, Message Channel, Producer/Consumer, Pub/Sub, Event-driven Integration, Competing Consumers, ack/redelivery, DLQ, idempotency.
3. Thiết kế: kiến trúc, hợp đồng message, định dạng log, topology RabbitMQ (exchange/queue/binding), luồng dữ liệu từng kịch bản.
4. Cài đặt: môi trường, cấu trúc mã nguồn, hướng dẫn chạy lại demo.
5. Kiểm thử: bảng TC, log/ảnh bằng chứng, output script verify.
6. Nhận xét: so sánh Work Queue và Pub/Sub, ưu/nhược điểm, giới hạn (at-least-once → cần idempotency), hướng mở rộng.

## 8. Rủi ro và cách xử lý

| Rủi ro | Cách xử lý |
|---|---|
| Máy thành viên không chạy được Docker | VM VMware cài RabbitMQ, hoặc 1 máy chạy broker, máy khác kết nối qua LAN (sửa `RABBITMQ_HOST` trong `.env`) |
| Log mỗi người một kiểu, khó verify | Bắt buộc dùng logger chung trong `src/common/logger.ts` |
| Lệch tên/tham số queue giữa các phần | Hằng số trong `src/common/config.ts`, khai báo qua `src/common/topology.ts` |
| Tin bị mất vì queue chưa tồn tại | `npm run setup` trước khi publish; publisher dùng `mandatory` và log `UNROUTABLE` |
| Demo không lặp lại được | `npm run reset` xóa queue/log/state; dữ liệu giả lập dùng seed cố định |
