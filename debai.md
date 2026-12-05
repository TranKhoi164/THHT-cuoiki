Phạm vi.  Ưu tiên mô hình thử nghiệm nhỏ, có thể chạy lại và chứng minh đúng nguyên lý.
Không yêu cầu xây dựng hệ thống thương mại hoàn chỉnh. Có thể sử dụng máy ảo VMware
Workstation, Python, MySQL, Postman, RabbitMQ hoặc Odoo Community nếu phù hợp với
chủ đề.
Sản phẩm nộp.  (1) Báo cáo có mô tả bài toán, kiến thức cần vận dụng, kiến trúc và luồng dữ
liệu; (2) mã nguồn/tệp cấu hình và dữ liệu giả lập; (3) hướng dẫn cài đặt, chạy lại demo; (4)
bằng chứng kiểm thử và nhận xét kết quả.
Yêu cầu chung.  Demo phải có hoạt động trao đổi dữ liệu/thông điệp thực tế giữa các thành
phần, không chỉ là hình ảnh giao diện. Ít nhất một tình huống lỗi hoặc ngoại lệ phải được kiểm
thử. Dữ liệu thử nghiệm là dữ liệu giả lập; không sử dụng dữ liệu cá nhân thực tế khi chưa
được phép.

Chủ đề 07. Tích hợp theo mô hình Message Queue và Publish/Subscribe

1. Mục tiêu và kiến thức cần trình bày: Message Queue, Publish/Subscribe (Pub/Sub),
Event-driven Integration, Producer, Consumer, Message Channel; phân phối thông điệp giữa
nhiều worker và nhiều ứng dụng đăng ký nhận sự kiện.
2. Bài toán và yêu cầu thực hiện: Giả lập Academic phát sự kiện student.enrolled. Xây dựng
hai kịch bản độc lập: (i) một queue được tiêu thụ bởi nhiều Finance Worker để phân chia tải;
(ii) cơ chế Pub/Sub phân phối bản sao sự kiện đến Finance, Notification và Analytics, mỗi
ứng dụng có queue/subscription tương ứng. Sử dụng RabbitMQ hoặc công cụ tương đương.
3. Sản phẩm và kết quả cần đạt: Thể hiện ID sự kiện và nhật ký nhận tin; chứng minh cùng
một thông điệp trong queue được một worker xử lý trong điều kiện xử lý thành công, còn các
subscriber nhận sự kiện theo đăng ký của mình; bổ sung một subscriber mà không sửa mã
publisher.