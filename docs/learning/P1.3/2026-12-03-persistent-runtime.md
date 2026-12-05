# P1.3d — Persistent runtime và identity theo vai trò

## 1. Mục tiêu và trạng thái

Hoàn thiện phần còn lại của P1.3: áp dụng named volumes đã phục hồi vào main
Compose, tách bootstrap/simulator/Spark identities, nghiệm thu quyền và recreate.
Kết quả chi tiết nằm ở [evidence](../../evidence/P1.3/2026-12-03-persistent-runtime.md),
lệnh vận hành ở [runbook](../../planning/persistent_runtime.md).

## 2. Nền tảng lý thuyết

Credential đúng không có nghĩa quyền đúng. Root credential giúp bootstrap tạo
bucket/user/policy; worker chỉ cần thao tác dữ liệu trong phạm vi vai trò. Nếu
mọi worker nhận root credential thì việc code chỉ truy cập vài bucket không phải
security boundary: request khác vẫn có thể truy cập toàn server.

Named volumes tách vòng đời dữ liệu khỏi container. External volumes yêu cầu
volume đã tồn tại; không tự tạo kho rỗng khi mapping thiếu. Kafka cần log path và
cluster ID nhất quán với backup, không chỉ một volume được khai báo trong YAML.

## 3. Luồng thực thi

PASS recovery + không writer đang chạy → adopt clone volumes → main Compose
healthchecks → init bucket/user/policy → simulator ghi G0 bằng user riêng → Spark
ghi/đọc Delta và checkpoint bằng user riêng → thử ngoài quyền → recreate ba
container → đối chiếu object bytes → resume stream và retry checkpoint → dừng.
Nguồn dp-kafka/dp-minio/dp-spark gốc không bị đổi hoặc khởi động.

Fixture Spark giữ stable source/sink/checkpoint theo prefix project. Trước recreate
có IDs 0–2; sau đó append 3–4 và chạy cùng checkpoint hai lần, kết quả đúng 0–4.
Đây là evidence cho fixture cụ thể, không là lời hứa exactly-once vô điều kiện.

## 4. Code/config thực tế

- [Main Compose](../../../docker/docker-compose.yml): external volumes, explicit
  Kafka logdir, internal network, init dependencies, env bắt buộc cho từng role.
- [Bootstrap](../../../docker/bootstrap-storage.sh) và
  [policies](../../../docker/policies/simulator.json): user simulator chỉ publish
  G0; Spark đọc G0 và ghi các bucket xử lý. Không dùng root env ngầm cho worker.
- [Acceptance runner](../../../scripts/accept_persistent_runtime.py): kiểm writer,
  sinh credentials riêng, giữ env ở data bị ignore, kiểm G0 bằng đọc Parquet thật,
  xác minh AccessDenied và chỉ recreate/stop project mới.
- [Spark probe](../../../scripts/check_service_storage.py): stream Delta với
  checkpoint S3A, so sánh ID chính xác và thử lại cùng checkpoint.
- [Contract tests](../../../tests/unit/test_deployment_contract.py): worker không
  nhận root, init phải thành công, không publish port mặc định và volume external.

## 5. Quan sát và quyết định engineering

Bootstrap chạy lại thành công với cùng credentials/policies. Không coi exit 0 của
simulator là đủ: G0 export hiện còn đường nuốt lỗi thuộc P1.4. Harness đọc object
mới và kiểm Parquet có đúng hai dòng nên chứng minh publication thật.

Trước adoption, kiểm tất cả container đang chạy xem có mount hai volume đích hay
không. Nếu có thì từ chối để tránh hai broker hoặc hai object-store writer trên
cùng dữ liệu. Giữ Compose cũ nguyên byte làm reference, không xóa để làm migration.

Policy root không được truyền vào Spark; runtime kiểm container env chỉ ở trong
process và không in giá trị. Các thao tác ngoài scope phải trả AccessDenied cụ thể;
lỗi kết nối hay object không tồn tại không được tính thành một lần deny hợp lệ.

## 6. Trade-offs

| Lựa chọn | Lợi ích | Giới hạn |
| --- | --- | --- |
| Adopt clone đã nghiệm thu | Có dữ liệu cũ và rollback, không reset nguồn | Tốn disk; cần giữ project name và một writer topology |
| User/policy theo role | Quyền được storage thực thi, không phụ thuộc code tự giới hạn | Chưa là governance theo persona hoặc quản lý secrets enterprise |
| Internal network, admin overlay riêng | Worker/broker không có host port mặc định | Operator Docker vẫn là trusted admin; Kafka chưa SASL/TLS |
| Probe nhỏ nhưng thật | Kiểm được IAM, Delta và checkpoint qua replacement | Chưa chứng minh outage/backlog, multipart lớn hoặc benchmark |

## 7. Kiểm thử và giới hạn

85 unit tests pass, không fail/skip; lint/format pass. Nghiệm thu Docker: bootstrap
lặp lại, simulator G0 hai dòng, Spark stream 3→5 dòng và retry không duplicate,
ba container thay ID, legacy object hashes giữ nguyên, sáu truy cập sai quyền bị
từ chối. Kafka offsets có kiểm recreate thực riêng; số liệu ở evidence.
Các baseline P1.3a–c được giữ đúng thời điểm, không cộng test counts lịch sử.

Không gọi model API, không thay billing, không deploy cloud và không coi đây là
toàn bộ ứng dụng BI/AI đã hoàn thành. P1.4 vẫn phải sửa source delivery/loss behavior.

## 8. Phỏng vấn và trả lời mẫu

**Vì sao phải test cả allow và deny?** Allow chứng minh credential hoạt động; deny
chứng minh credential không quá quyền. Tôi chạy simulator/Spark thật rồi thử write/
read sai bucket với AccessDenied, tránh nhận nhầm network error là enforcement.

**Làm sao tránh simulator báo thành công giả?** Hiện export vẫn có failure path
nuốt lỗi, nên harness không tin exit 0 đơn lẻ. Nó kiểm object mới qua storage và
đọc Parquet đúng hai dòng. Fix fail-visible sẽ làm ở P1.4, không che limitation.

**Checkpoint còn nguyên có đủ chưa?** Chưa. Tôi dùng checkpoint đó để resume thật
sau khi thay container, append hai ID và chạy lại cùng checkpoint. Sink đúng năm
ID, không tăng thành bảy. Điều này bổ sung evidence xử lý cho việc kiểm hash file.

**Vì sao không recreate container gốc ngay?** Clone cho phép kiểm migration mà còn
nguồn rollback. Main Compose mới thực sự dùng clone volumes đã được restore và
nghiệm thu; container gốc giữ nguyên. Sau này cleanup cần retention quyết định rõ.

## 9. Keywords và nguồn

Least privilege; IAM user/policy; bootstrap identity; negative authorization;
external volume; writer exclusion; checkpoint continuation; container recreation.
Context7: `/minio/mc` và `/docker/compose`; syntax được kiểm bằng binary local.
[MinIO client](https://github.com/minio/mc),
[Compose volumes](https://docs.docker.com/reference/compose-file/volumes/).

## 10. Tự kiểm tra và bước tiếp theo

Giải thích vì sao test phát hiện AccessDenied không được chấp nhận nếu credential
không hợp lệ từ đầu. Sau P1.3, bước tiếp theo theo roadmap là P1.4: strict Kafka
loss handling, producer delivery/flush accounting và lỗi G0 publication phải fail.
