# Kế hoạch thực hiện – Chủ đề 07: Tích hợp theo mô hình Message Queue và Publish/Subscribe

## 1. Tóm tắt yêu cầu đề bài

| Yêu cầu | Cách đáp ứng |
|---|---|
| Academic phát sự kiện `student.enrolled` | Service `academic_publisher.py` sinh sự kiện từ dữ liệu giả lập, mỗi sự kiện có `event_id` (UUID) |
| Kịch bản (i): 1 queue, nhiều Finance Worker chia tải | Queue `finance.enrollment.tasks`, 3 worker, `prefetch_count=1`, ack thủ công |
| Kịch bản (ii): Pub/Sub tới Finance, Notification, Analytics | Exchange `academic.events` (type `topic`), mỗi subscriber có queue riêng bind `student.enrolled` |
| Thể hiện ID sự kiện và nhật ký nhận tin | Log có cấu trúc (JSON lines): `event_id`, `consumer`, `worker_id`, `status`, `timestamp` → ghi file `logs/*.log` |
| Chứng minh 1 message trong queue chỉ được 1 worker xử lý (khi thành công) | Script `verify_scenario1.py` đối chiếu log: mỗi `event_id` xuất hiện đúng 1 lần với `status=ACK` |
| Chứng minh mỗi subscriber nhận đủ bản sao | Script `verify_scenario2.py`: mỗi `event_id` xuất hiện ở đủ 3 subscriber |
| Thêm subscriber mà không sửa mã publisher | Thêm `audit_subscriber.py` (hoặc Library/Dormitory), chỉ tạo queue + binding mới; chứng minh bằng `git diff`/hash file publisher không đổi |
| Ít nhất 1 tình huống lỗi | Worker crash trước ack → redelivery; message lỗi (poison) → Dead Letter Queue; subscriber offline → message tồn trong queue, nhận lại khi online |
| Dữ liệu giả lập | `data/students.csv` sinh bằng Faker (không dùng dữ liệu thật) |

## 2. Công nghệ

- **RabbitMQ 3.x (management)** chạy bằng Docker Compose (hoặc cài trên VM VMware nếu nhóm muốn) – UI tại `http://localhost:15672`.
- **Python 3.11** + thư viện `pika`, `faker`, `python-dotenv`.
- (Tùy chọn) **MySQL** cho Analytics lưu thống kê; nếu thiếu thời gian dùng SQLite/file JSON.
- **Postman/curl**: gọi RabbitMQ Management HTTP API để chụp trạng thái queue làm bằng chứng.

## 3. Kiến trúc

```
                         Kịch bản (i) – Work Queue (Competing Consumers)
 ┌──────────────┐  default/direct exchange   ┌────────────────────────────┐   ┌─ Finance Worker 1
 │  Academic    │ ─────────────────────────▶ │ finance.enrollment.tasks   │ ──┼─ Finance Worker 2
 │  Publisher   │                            │ (durable, DLX → finance.dlq)│   └─ Finance Worker 3
 └──────────────┘                            └────────────────────────────┘

                         Kịch bản (ii) – Publish/Subscribe
 ┌──────────────┐   routing key            ┌──────────────────┐   ┌─ q.finance.student-enrolled      → Finance Subscriber
 │  Academic    │   student.enrolled  ───▶ │ academic.events  │ ──┼─ q.notification.student-enrolled → Notification Subscriber
 │  Publisher   │                          │ (topic exchange) │   ├─ q.analytics.student-enrolled    → Analytics Subscriber
 └──────────────┘                          └──────────────────┘   └─ q.audit.student-enrolled        → Audit Subscriber (bổ sung sau)
```

Nguyên tắc: **subscriber tự khai báo queue và binding của mình** → publisher chỉ biết exchange + routing key, không biết có bao nhiêu subscriber.

### Hợp đồng thông điệp (chốt trong ngày đầu, cả nhóm dùng chung)

```json
{
  "event_id": "8f1c2e5a-....",
  "event_type": "student.enrolled",
  "occurred_at": "2026-11-25T09:00:00Z",
  "source": "academic",
  "data": {
    "student_id": "SV0001",
    "full_name": "Nguyen Van A (giả lập)",
    "course_id": "INT1234",
    "semester": "2026-1",
    "credits": 3
  }
}
```

Header AMQP: `message_id = event_id`, `content_type = application/json`, `delivery_mode = 2` (persistent).

### Cấu trúc thư mục dự kiến

```
thht/
├── docker-compose.yml
├── rabbitmq/definitions.json        # (tùy chọn) khai báo sẵn exchange/queue
├── .env.example
├── requirements.txt
├── common/                          # config, kết nối, logger JSON, schema
├── data/generate_students.py, students.csv
├── publisher/academic_publisher.py  # --mode workqueue | pubsub, --count N, --bad N
├── scenario1_workqueue/finance_worker.py, verify_scenario1.py
├── scenario2_pubsub/finance_sub.py, notification_sub.py, analytics_sub.py,
│                    audit_sub.py, verify_scenario2.py
├── scripts/                         # run_demo1.ps1, run_demo2.ps1, reset.ps1
├── logs/
├── evidence/                        # ảnh chụp, log mẫu, output verify
└── report/                          # báo cáo
```

## 4. Phân công 3 người

### Người 1 – Hạ tầng, Publisher, dữ liệu giả lập, tích hợp (Leader)

1. Dựng `docker-compose.yml` RabbitMQ (management, volume, user/pass qua `.env`).
2. Module `common/`: kết nối có retry, logger JSON lines, hàm build/validate message theo hợp đồng.
3. `data/generate_students.py` (Faker, locale `vi_VN`) → `students.csv` ~100 bản ghi.
4. `academic_publisher.py`:
   - `--mode workqueue`: gửi vào `finance.enrollment.tasks`.
   - `--mode pubsub`: publish lên `academic.events` với routing key `student.enrolled`.
   - `--bad N`: chèn N message hỏng (thiếu `student_id`) để test DLQ.
   - Bật **publisher confirms**, log mỗi `event_id` đã gửi vào `logs/publisher.log`.
5. Script chạy lại demo (`run_demo1.ps1`, `run_demo2.ps1`, `reset.ps1`), file `README` hướng dẫn cài đặt.
6. Tích hợp, review code 2 bạn còn lại, ghép báo cáo cuối.

**Báo cáo phụ trách:** Mô tả bài toán, kiến trúc tổng thể, luồng dữ liệu, hướng dẫn cài đặt/chạy lại.

### Người 2 – Kịch bản (i): Work Queue với nhiều Finance Worker

1. `finance_worker.py --id W1`:
   - Khai báo queue durable với `x-dead-letter-exchange` → `finance.dlx` → `finance.dlq`.
   - `basic_qos(prefetch_count=1)`, `auto_ack=False`.
   - Xử lý giả lập (sleep ngẫu nhiên 0.5–2s, tính học phí = credits × đơn giá), log `RECEIVED` → `ACK`.
   - Message không hợp lệ → `basic_nack(requeue=False)` → vào DLQ, log `REJECTED`.
   - Cờ `--crash-after K`: worker tự thoát sau khi nhận message thứ K mà **chưa ack** (test redelivery).
   - Idempotency: lưu `event_id` đã xử lý (file/SQLite dùng chung) để bỏ qua bản trùng khi redelivered.
2. `verify_scenario1.py`: đọc log, in bảng phân bố tải theo worker, kiểm tra mỗi `event_id` có đúng 1 `ACK`, liệt kê message trong DLQ, message `redelivered=True`.
3. Test case TC1–TC4 (mục 5).

**Báo cáo phụ trách:** Lý thuyết Message Queue, Competing Consumers, ack/prefetch/redelivery/DLQ; kết quả kịch bản (i).

### Người 3 – Kịch bản (ii): Publish/Subscribe và subscriber bổ sung

1. Lớp cơ sở `BaseSubscriber` (khai báo exchange, queue riêng durable, binding `student.enrolled`, ack thủ công, log).
2. Ba subscriber:
   - **Finance**: ghi công nợ học phí giả lập.
   - **Notification**: "gửi email" giả lập (in ra console + log).
   - **Analytics**: cộng dồn số đăng ký theo môn/học kỳ (MySQL/SQLite/JSON).
3. **Audit subscriber** bổ sung (subscribe `student.*` hoặc `#`) – viết sau khi publisher đã "đóng băng", chứng minh không sửa publisher (so sánh SHA256 file publisher trước/sau, chụp binding mới trên UI).
4. `verify_scenario2.py`: ma trận `event_id × subscriber`, kiểm tra mỗi sự kiện có mặt ở mọi subscriber đã đăng ký.
5. Test case TC5–TC8.

**Báo cáo phụ trách:** Lý thuyết Pub/Sub, Event-driven Integration, Message Channel, so sánh exchange fanout/direct/topic; kết quả kịch bản (ii).

### Việc chung cả nhóm
- Ngày đầu: thống nhất hợp đồng message, tên exchange/queue, format log (mục 3).
- Mỗi người tự chụp bằng chứng phần mình vào `evidence/` theo quy ước tên `TCx_mota.png`.
- Buổi tổng duyệt demo trước khi nộp.

## 5. Kịch bản kiểm thử

| TC | Kịch bản | Bước | Kết quả mong đợi | Phụ trách |
|---|---|---|---|---|
| TC1 | (i) Chia tải | Chạy 3 worker, publish 30 event | Mỗi worker xử lý ~10; mỗi `event_id` ACK đúng 1 lần | Người 2 |
| TC2 | (i) Worker chết khi đang xử lý | W1 `--crash-after 3`, publish 20 | Message chưa ack của W1 được giao lại cho W2/W3 (`redelivered=True`), không mất message | Người 2 |
| TC3 | (i) Message lỗi | Publish 20 + `--bad 2` | 2 message vào `finance.dlq`, 20 message còn lại xử lý bình thường | Người 2 |
| TC4 | (i) Thêm worker khi đang chạy | Publish 50 với 1 worker, sau 5s bật thêm 2 | Tải được chia lại, queue rút nhanh hơn | Người 2 |
| TC5 | (ii) Fan-out | Bật 3 subscriber, publish 10 | Mỗi subscriber nhận đủ 10 event, cùng `event_id` | Người 3 |
| TC6 | (ii) Subscriber offline | Tắt Notification, publish 10, bật lại | Notification nhận bù đủ 10 (queue durable giữ tin) | Người 3 |
| TC7 | (ii) Thêm subscriber Audit | Không sửa publisher, chạy Audit, publish 10 | Audit nhận 10 event mới; hash publisher không đổi | Người 3 |
| TC8 | (ii) Subscriber xử lý lỗi | Analytics ném exception với 1 event | Chỉ Analytics bị ảnh hưởng (nack/DLQ), Finance/Notification vẫn nhận bình thường | Người 3 |
| TC9 | Hạ tầng | Tắt RabbitMQ khi publisher chạy | Publisher retry/báo lỗi rõ ràng, không crash im lặng | Người 1 |

Bằng chứng cho mỗi TC: log terminal, output script verify, ảnh RabbitMQ UI (queues, bindings, message rates).

## 6. Tiến độ (2 tuần)

| Giai đoạn | Thời gian | Người 1 | Người 2 | Người 3 |
|---|---|---|---|---|
| G1 – Khởi động | Ngày 1–2 | Docker RabbitMQ, `common/`, chốt hợp đồng | Đọc tài liệu work queue, khung worker | Đọc tài liệu pub/sub, khung `BaseSubscriber` |
| G2 – Phát triển | Ngày 3–6 | Publisher (2 mode, confirms, `--bad`), dữ liệu giả lập | Worker đầy đủ ack/prefetch/DLQ/crash | 3 subscriber + Analytics lưu trữ |
| G3 – Kiểm thử | Ngày 7–9 | Script chạy demo, TC9, "đóng băng" publisher | TC1–TC4 + `verify_scenario1.py` | Audit subscriber, TC5–TC8 + `verify_scenario2.py` |
| G4 – Báo cáo | Ngày 10–12 | Ghép báo cáo, README cài đặt | Viết phần (i) + bằng chứng | Viết phần (ii) + bằng chứng |
| G5 – Tổng duyệt | Ngày 13–14 | Chạy lại demo từ đầu trên máy sạch, sửa lỗi, nộp | Hỗ trợ | Hỗ trợ |

**Mốc kiểm tra:** cuối ngày 2 (RabbitMQ chạy, gửi/nhận được 1 message), cuối ngày 6 (2 kịch bản chạy end-to-end), cuối ngày 9 (đủ bằng chứng TC1–TC9).

## 7. Dàn ý báo cáo

1. Giới thiệu bài toán và phạm vi.
2. Cơ sở lý thuyết: Message Queue, Message Channel, Producer/Consumer, Pub/Sub, Event-driven Integration, Competing Consumers, ack/redelivery, DLQ, idempotency.
3. Thiết kế: kiến trúc, hợp đồng message, topology RabbitMQ (exchange/queue/binding), luồng dữ liệu từng kịch bản.
4. Cài đặt: môi trường, cấu trúc mã nguồn, hướng dẫn chạy lại demo.
5. Kiểm thử: bảng TC, log/ảnh bằng chứng, output script verify.
6. Nhận xét: so sánh Work Queue và Pub/Sub, ưu/nhược điểm, giới hạn (at-least-once → cần idempotency), hướng mở rộng.

## 8. Rủi ro và cách xử lý

| Rủi ro | Cách xử lý |
|---|---|
| Máy thành viên không chạy được Docker | Dùng VM VMware cài RabbitMQ, hoặc 1 máy chạy broker, các máy khác kết nối qua LAN |
| Log mỗi người một kiểu, khó verify | Bắt buộc dùng logger chung trong `common/` |
| Lệch tên queue/exchange giữa các phần | Khai báo hằng số tập trung trong `common/config.py` |
| Demo không lặp lại được | `reset.ps1` xóa queue/log, dữ liệu giả lập dùng seed cố định |
