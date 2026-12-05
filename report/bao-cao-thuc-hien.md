# Báo cáo thực hiện – Chủ đề 07: Message Queue và Publish/Subscribe

*Ngày 05/12/2026. Báo cáo tình hình làm đến hiện tại, dành cho cả nhóm. Đây chưa phải báo cáo nộp cuối kỳ.*

## 1. Tóm tắt

- **Đã có:** toàn bộ mã nguồn cho cả 2 kịch bản, chạy được trên RabbitMQ 4.1 thật (Docker) với Node.js 22 + TypeScript.
- **Đã kiểm thử:** **10/10 test case PASS** (TC1–TC9 và TC2b), chạy tự động từ trạng thái sạch. Output verify được lưu trong `evidence/`.
- **Đủ mọi yêu cầu trong [debai.md](../debai.md):** có trao đổi message thật giữa các tiến trình, có nhiều tình huống lỗi, chỉ dùng dữ liệu giả lập.
- **Còn lại cho nhóm:** chụp ảnh giao diện RabbitMQ, viết báo cáo nộp, commit code (xem mục 6).

## 2. Đã làm những gì

**Kế hoạch ([plan.md](../plan.md))**
- Đổi công nghệ từ Python sang TypeScript.
- Review 2 lượt, sửa 16 điểm. Chính là: khai báo queue tập trung để tránh lỗi lệch tham số, tạo sẵn queue trước khi publish (TC6), cách tạo lỗi riêng cho TC8, thêm TC2b để kiểm chứng idempotency, chốt định dạng log và danh sách trạng thái.

**Mã nguồn**

| Thành phần | File | Vai trò |
|---|---|---|
| Hạ tầng | `docker-compose.yml`, `.env.example` | RabbitMQ 4.1 + giao diện quản lý |
| Dùng chung | `src/common/*` | Tên queue/exchange, kết nối có thử lại, khai báo queue + DLQ, logger JSON lines, kiểm tra message bằng `zod` |
| Dữ liệu giả lập | `src/data/generate-students.ts` → `data/students.csv` | 100 sinh viên, Faker locale `vi`, seed cố định |
| Producer | `src/publisher/academic-publisher.ts` | 2 chế độ `workqueue` / `pubsub`, publisher confirms, `--bad` tạo message hỏng, tự kết nối lại khi broker sập |
| Kịch bản (i) | `src/scenario1-workqueue/finance-worker.ts` | `prefetch(1)`, ack thủ công, DLQ, `--crash-after` / `--crash-stage`, chống xử lý trùng |
| Kịch bản (ii) | `src/scenario2-pubsub/*` | `BaseSubscriber` + Finance, Notification, Analytics, và Audit (thêm sau) |
| Kiểm chứng | `verify-scenario1.ts`, `verify-scenario2.ts` | Đối chiếu log với trạng thái thật trên broker, in PASS/FAIL |
| Tiện ích | `src/scripts/setup.ts`, `reset.ts`, `hash-publisher.ts` | Tạo/xoá topology, lưu và so hash publisher |
| Hướng dẫn | `README.md` | Cài đặt, chạy lại từng TC |

## 3. Đối chiếu với đề bài

| Yêu cầu trong đề | Đáp ứng | Bằng chứng |
|---|---|---|
| Giả lập Academic phát `student.enrolled` | `academic-publisher.ts` | Mọi file `evidence/TC*_output.txt` |
| (i) 1 queue, nhiều Finance Worker chia tải | 3 worker trên `finance.enrollment.tasks` | TC1, TC4 |
| (ii) Pub/Sub tới Finance, Notification, Analytics, mỗi bên có queue riêng | Topic exchange `academic.events` + 3 queue riêng | TC5 |
| Thể hiện ID sự kiện và nhật ký nhận tin | `event_id` trong mọi dòng log `logs/*.log` | Ma trận `event_id × subscriber` của `verify2` |
| 1 message trong queue chỉ do 1 worker xử lý khi thành công | `verify1` kiểm từng event | TC1: 30/30 event được xử lý đúng 1 lần |
| Subscriber nhận sự kiện theo đăng ký của mình | Mỗi subscriber đòi đủ các event phát sau khi đăng ký | TC5, TC7 |
| Thêm subscriber mà không sửa publisher | `audit-sub.ts` tự tạo queue và binding `student.*` | TC7: hash `KHÔNG ĐỔI`, Audit nhận 10/10 |
| Ít nhất 1 tình huống lỗi | Có 6 tình huống | TC2, TC2b, TC3, TC6, TC8, TC9 |
| Dữ liệu giả lập | Faker, seed cố định | `data/students.csv` |
| Sản phẩm (2): mã nguồn, cấu hình, dữ liệu | Đã có | Toàn bộ repo |
| Sản phẩm (3): hướng dẫn cài đặt, chạy lại | Đã có | `README.md` |
| Sản phẩm (4): bằng chứng kiểm thử | Đã có output verify | `evidence/`, **còn thiếu ảnh chụp** |
| Sản phẩm (1): báo cáo nộp | **Chưa** | Dàn ý ở plan mục 7 |

## 4. Kết quả kiểm thử

Mỗi TC chạy sau `reset` + `setup`. Số liệu lấy từ `evidence/TCx_output.txt`.

| TC | Kịch bản | Kết quả thực tế | |
|---|---|---|---|
| TC1 | Chia tải 30 event cho 3 worker | W1/W2/W3 = 11/9/10; 30/30 event xử lý đúng 1 lần | PASS |
| TC2 | W1 chết **trước khi xử lý** message thứ 3 | Message đó được giao lại cho W2 (`redelivered`) rồi ACK; 20/20, không mất | PASS |
| TC2b | W1 chết **sau khi xử lý, trước khi ack** | W3 nhận bản giao lại, ghi `DUPLICATE`; sổ học phí 20 dòng cho 20 event, không tính tiền 2 lần | PASS |
| TC3 | 20 hợp lệ + 2 hỏng | 2 `REJECTED`, `finance.dlq` = 2; 20/20 hợp lệ xử lý bình thường | PASS |
| TC4 | 50 event, 1 worker, sau 5 giây thêm 2 worker | W1/W2/W3 = 20/14/16; 50/50 | PASS |
| TC5 | Fan-out 10 event | Finance, Notification, Analytics đều nhận 10/10, cùng `event_id` | PASS |
| TC6 | Notification tắt khi publish | Lúc tắt: nhận 0/10, queue giữ 10 tin chờ. Bật lại: nhận đủ 10/10 | PASS |
| TC7 | Thêm Audit, không sửa publisher | `hash:check` = `KHÔNG ĐỔI`; Audit nhận 10/10 | PASS |
| TC8 | Analytics lỗi với SV0003 | Analytics 9 ACK + 1 `FAILED`, DLQ riêng = 1; Finance/Notification vẫn 10/10 | PASS |
| TC9 | Tắt RabbitMQ khi đang publish 30 event | Publisher ghi `PUBLISH_RETRY`, kết nối lại và gửi tiếp, 30/30 được xác nhận; worker báo `MẤT KẾT NỐI`; chạy lại worker thì xử lý đủ 30/30. Message persistent không mất qua lần restart broker | PASS |

## 5. Lỗi phát hiện khi chạy thử và review

| # | Lỗi | Phát hiện qua | Đã sửa |
|---|---|---|---|
| 1 | Verify tính sai TC2b: coi event `DUPLICATE` là "chưa xử lý" | Chạy TC2b | Tiêu chí mới: mỗi event được **ghi sổ đúng 1 lần** và đã rời queue (ACK hoặc DUPLICATE), không bao giờ có 2 ACK |
| 2 | Worker sập kèm stack trace khó đọc khi broker tắt (`nack` trên channel đã đóng) | Chạy TC9 | Bắt lỗi; consumer in "MẤT KẾT NỐI… message chưa ack sẽ được giao lại" rồi thoát |
| 3 | Thông báo lỗi kết nối bị rỗng (`ECONNREFUSED` có message trống) | Chạy TC9 | Hiển thị mã lỗi |
| 4 | Finance Subscriber có thể ghi nợ 2 lần khi publisher gửi lại sau lỗi | Review lượt 2 | Thêm kiểm tra trùng theo `event_id` |
| 5 | Tên sinh viên giả lập bị đảo thứ tự kiểu tây ("Cát Tường Đỗ") | Xem dữ liệu sinh ra | Ghép họ trước, tên sau |
| 6 | Thiếu README và bằng chứng cho sản phẩm nộp (3), (4) | Review lượt 2 (đối chiếu đề) | Viết `README.md`, lưu output vào `evidence/` |

## 6. Giới hạn và việc còn lại

**Giới hạn của thiết kế (nên nêu trong phần Nhận xét của báo cáo nộp)**
- Giao nhận là **at-least-once**: publisher gửi lại sau lỗi nên có thể sinh bản trùng. Finance Worker, Finance Subscriber và Analytics đã chặn trùng; Notification có thể "gửi email" 2 lần.
- Consumer không tự kết nối lại: khi mất kết nối thì báo rõ ràng rồi thoát, cần chạy lại bằng tay. Không mất message vì message chưa ack được giao lại.
- Lưu trữ dùng file JSON thay cho MySQL. Đề không bắt buộc MySQL.

**Việc nhóm cần làm tiếp**
1. **Commit code** để chốt mốc đóng băng publisher. Hash đã lưu ở `evidence/publisher.sha256` lúc `2026-12-05T04:56:18Z`. Sau commit, `git diff <commit> -- src/publisher/` dùng làm bằng chứng thứ hai cho TC7.
2. **Chụp ảnh RabbitMQ UI** (`http://localhost:15672`) theo tên `TCx_mota.png`: danh sách queue, binding của `academic.events` (thấy Audit bind `student.*`), biểu đồ message rate ở TC4, số message trong DLQ ở TC3/TC8.
3. **Viết báo cáo nộp** theo dàn ý plan mục 7. Người 2 viết phần (i), Người 3 viết phần (ii), Người 1 ghép.
4. **Tổng duyệt** trên một máy sạch theo đúng `README.md`.

Ngoài kế hoạch (plan) ban đầu: code đã được viết sẵn hết. Vì vậy phân công ở plan mục 4 nên chuyển thành "mỗi người **đọc hiểu, chạy lại và tự giải thích được** phần của mình", vì lúc vấn đáp ai cũng có thể bị hỏi về code.
