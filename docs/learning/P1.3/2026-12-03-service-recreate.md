# P1.3b — Dữ liệu còn đúng sau khi thay container

## 1. Mục tiêu, phạm vi và trạng thái

Đã nghiệm thu clone startup và recreate Kafka/MinIO từ backup thật.
P1.3b PASS; **P1.3 tổng thể vẫn PARTIAL** vì còn config, service credentials và
adoption vào deployment chính. [Evidence](../../evidence/P1.3/2026-12-03-service-recreate.md)
giữ cả lần fail và pass; [runbook](../../planning/service_recovery.md) có lệnh chạy lại.

## 2. Nền tảng lý thuyết

File restore, service startup và phục hồi xử lý là ba tầng khác nhau. Backup khớp
SHA256 vẫn có thể không chạy được nếu volume root không có quyền ghi. Service
healthy cũng chưa chứng minh dữ liệu đúng; phải so sánh dữ liệu trước/sau thay
container. Spark resume cần kiểm chứng identity/checkpoint và idempotency riêng.

Named volume sống độc lập với container. `force-recreate` thay container nhưng
giữ external volume đã chỉ định. Chọn external volume và biến bắt buộc giúp tránh
Compose tự tạo volume rỗng khi người vận hành chưa restore dữ liệu.

## 3. Luồng thực thi và kết quả

Backup đã xác minh → clone volume mới → restore đúng root/ownership → healthcheck
→ đọc snapshot object và offsets → ghi probe → thay hai container → đối chiếu
snapshot và đọc marker → dừng clone. Original dp-kafka/dp-minio/dp-spark luôn dừng.

Có 172 object cũ (10 checkpoint, 9 Delta log objects), offsets 6 partition cũ.
Sau thêm probe là 173 object và 7 partition; mọi object giữ nguyên SHA256 qua
recreate, Kafka đọc đúng marker. Hai container IDs thay hết, không phải chỉ restart.

## 4. Code/config thực tế

- [rehearse_recovery.py](../../../scripts/rehearse_recovery.py): kiểm archive,
  lấy cluster ID từ `meta.properties`, tạo volume/project riêng, điều phối restore,
  startup, snapshots, recreate và stop trong `finally`.
- [compose.recovery.yml](../../../docker/compose.recovery.yml): volume external
  bắt buộc; `KAFKA_LOG_DIRS` rõ ràng; healthcheck; network data internal; chỉ S3
  inspection port trên loopback, không publish Kafka hay console.
- `object_snapshot`: paginator đọc toàn bộ current objects, ghi tuple
  bucket/key/size/SHA256 rồi sort. ETag không được dùng thay cho content hash.
- [Snapshot tests](../../../tests/unit/test_recovery_snapshot.py): cùng số byte
  nhưng checkpoint thay nội dung phải khác; pagination/list order không làm khác snapshot.

## 5. Vấn đề quan sát và quyết định engineering

Attempt 01 thất bại: Kafka không ghi được checkpoint tạm do permission denied.
Strip prefix tar đồng thời bỏ root-directory metadata; volume root còn root-owned.
Fix là đọc uid/gid/mode của `kafka-logs` từ archive, áp dụng đúng vào clone root.
Không sửa quyền original volume, không chạy Kafka bằng root để che lỗi.
Attempt 02 startup/recreate PASS. Giữ cả hai attempt để truy vết.

MinIO dùng root identity/password mới sinh, lưu trong thư mục data bị ignore.
Điều đó chứng minh clone hoạt động với credentials khác mặc định; chưa chứng minh
tách quyền bootstrap và simulator/Spark vì các service identities đó chưa triển khai.

## 6. Trade-offs và alternatives

| Lựa chọn | Lợi ích | Giới hạn |
| --- | --- | --- |
| Clone riêng thay vì đổi ngay stack gốc | Rollback rõ ràng, không đặt dữ liệu gốc vào rủi ro migration | Tốn volume/backup disk; chưa chuyển deployment chính |
| Snapshot bytes và offsets | Phát hiện mất object/checkpoint hoặc thay offset | Offset không chứng minh mọi payload Kafka cũ |
| Giữ external volume khi recreate | Đúng vòng đời dữ liệu | Cần mapping/restore trước; mất volume vẫn cần backup |
| Credentials mới cho rehearsal | Không dùng ngầm giá trị mặc định | Root credential chưa phải service account quyền tối thiểu |

## 7. Kiểm thử và giới hạn

- Lần đầu exit 1 do Kafka permissions; lần hai exit 0 sau sửa đúng clone root.
- 56 unit tests pass, 0 fail/error/skip; lint/format pass.
- Compose thiếu RECOVERY_* bị từ chối exit 1 trước deployment.
- Hai service qua healthcheck và thay container thật; object hashes/offsets/probe khớp.
- Không tuyên bố Spark streaming resume, historical Kafka payload equality,
  full-stack security hoặc GitHub CI đã chạy trong batch này.

## 8. Câu hỏi phỏng vấn và trả lời mẫu

**Backup đã kiểm hash, vì sao startup vẫn lỗi?** Hash kiểm bytes, không đảm bảo
metadata của mount root sau đổi layout. Kafka appuser cần ghi checkpoint vào root;
strip prefix làm mất directory ownership. Tôi tái tạo metadata đúng từ archive,
chạy lại trên clone mới và giữ failure evidence.

**Làm sao chứng minh recreate thực sự không mất dữ liệu?** Tôi kiểm hai tập container
IDs không giao nhau, so sánh hash toàn bộ current S3 objects và latest partition
offsets trước/sau, rồi consume marker được ghi trước thay container. Kết luận được
giới hạn ở các checks ấy; Spark processing recovery phải có testcase riêng.

**Vì sao không dùng ETag để kiểm toàn vẹn object?** ETag không luôn là content MD5,
ví dụ multipart hoặc cấu hình mã hóa có thể khác. Tôi đọc bytes và tính SHA256;
unit test còn kiểm trường hợp payload đổi nhưng số lượng/kích thước giữ nguyên.

**Đã thay root password có nghĩa governance hoàn thành chưa?** Chưa. Batch này
chỉ kiểm non-default root credentials cho clone. Service accounts, policy scope,
init/simulator/Spark config precedence và negative authorization phải kiểm riêng.

## 9. Keywords và tài liệu

Container replacement; named/external volume; uid/gid/mode; KRaft cluster identity;
checkpoint persistence; object content hash; paginated snapshot; loopback binding.
Context7: Compose `/docker/compose`, boto3 `/boto/boto3`; Kafka 3.8 docs không có,
bản gần nhất 3.9.2 được trả về, runtime và CLI test vẫn Kafka 3.8.0.
[Compose up](https://docs.docker.com/reference/cli/docker/compose/up/),
[boto3 paginators](https://boto3.amazonaws.com/v1/documentation/api/latest/guide/paginators.html).

## 10. Tự kiểm tra và bước tiếp theo

Giải thích vì sao 10 checkpoint objects còn nguyên chưa đủ kết luận stream resume
không duplicate. Batch kế tiếp vẫn P1.3: thống nhất CLI > environment > config,
tách bootstrap/service credentials và kiểm chứng init/simulator/Spark với non-default
credentials, rồi quyết định adoption layout persistent đã nghiệm thu.
