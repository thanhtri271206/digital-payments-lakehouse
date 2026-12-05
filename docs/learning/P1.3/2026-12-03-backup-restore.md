# P1.3a — Backup đúng nơi dữ liệu đang tồn tại

## 1. Mục tiêu và trạng thái

Đã nghiệm thu batch bảo toàn dữ liệu: 8 archive được restore và đối chiếu thành
công, 54 unit tests pass. **P1.3 tổng thể vẫn PARTIAL** vì chưa migrate/recreate
service, thống nhất config/credentials hoặc nghiệm thu network boundaries.
[Evidence](../../evidence/P1.3/2026-12-03-backup-restore.md) và
[runbook](../../planning/backup_restore.md) ghi lệnh và giới hạn chính xác.

## 2. Nền tảng lý thuyết

Container writable layer, anonymous volume và named volume có vòng đời khác nhau.
Mount tồn tại không chứng minh ứng dụng ghi vào đó. Kafka hiện có volume ở
`/var/lib/kafka/data` nhưng log thực ở `/tmp/kafka-logs` trong writable layer.
Recreate container trước khi backup đường dẫn thực có thể làm mất khả năng truy cập log.

Backup thành công khi tạo được tar chỉ chứng minh lệnh copy kết thúc. Restore
sang volume mới rồi đối chiếu nội dung mới chứng minh file-level recoverability.
Nó vẫn chưa chứng minh Kafka khởi động được, cluster metadata đúng hay checkpoint
Spark tiếp tục xử lý chính xác. Các tầng nghiệm thu phải được phân biệt.

## 3. Luồng và kết quả

Inspect container đã dừng → xác định mount và writable paths → archive read-only
→ SHA256 → restore sang volume mới → recapture → so sánh hash và metadata.
Nguồn không bị đổi mount, khởi động hoặc xóa. Có 633 file: 46 Kafka, 225 MinIO,
362 evidence/checkpoint Spark; ba volume Kafka khai báo rỗng cũng được giữ snapshot.

## 4. Code thực tế

[backup_runtime.py](../../../scripts/backup_runtime.py) kiểm tra writer dừng trước
khi backup. `archive_manifest` từ chối path traversal, external links và member
trùng tên. Mỗi regular file có SHA256; mode, uid, gid, type và link metadata cũng
được so sánh. `manifest.json` chỉ PASS sau mọi entry verified.

Pytest có alias `*current` dùng absolute symlink tới đường dẫn cũ. Raw archive giữ
nguyên; archive restore bỏ 19 alias tiện dụng, giữ mọi regular file checkpoint.
Script không phải backup agent tổng quát: phạm vi gắn với layout legacy đã inspect.

## 5. Lỗi quan sát và quyết định

Lần đầu từ chối symlink ở Spark `/tmp`; không tắt kiểm tra an toàn để làm xanh.
Đã thu hẹp vào ba thư mục evidence và tách alias khỏi dữ liệu cần restore.
Lần hai báo mismatch Kafka: recapture thêm entry `.` của mount root; không có
entry chung nào đổi metadata. Đã loại mount root khỏi phép so sánh, tiếp tục so
sánh mọi member thực. Lần ba toàn bộ restore PASS. Các lần thất bại vẫn được giữ.

## 6. Trade-offs

| Lựa chọn | Lợi ích | Giới hạn |
| --- | --- | --- |
| Offline snapshot | Không có writer thay file giữa lúc copy | Cần downtime; không tự chứng minh online recovery |
| Giữ nguồn và restore clone | Có rollback, không phá dữ liệu cũ | Tốn thêm disk cho archive, recapture và volume |
| Hash từng file và metadata | Phát hiện cùng số file nhưng sai offset bytes | Chưa chứng minh semantics ứng dụng |
| Giữ raw Spark, bỏ alias ở restore | Giữ evidence gốc, tránh absolute link không an toàn | Alias current không dùng được ở bản restore |

## 7. Kiểm thử và giới hạn

54 unit tests pass, gồm bốn ca mới: đổi checkpoint bytes phải khác manifest;
hai kiểu path escape bị từ chối; external symlink bị từ chối. Ruff pass.
Restore thật xác minh 8 archive, 153,136,128 bytes; không phải mock.
Không chạy lại Spark regression vì batch này chưa sửa pipeline.
Chưa nghiệm thu startup từ clone, container replacement hoặc non-default credentials.

## 8. Phỏng vấn và trả lời mẫu

**Vì sao thêm named volume chưa chắc giải quyết mất dữ liệu?** Vì phải mount đúng
nơi ứng dụng ghi. Kafka này ghi `/tmp/kafka-logs`, khác volume cấu hình. Tôi inspect
cả mount và writable layer, backup trước, rồi mới lên mapping migration.

**Làm sao biết backup dùng được?** Tôi restore thật sang volume mới và so sánh
hash, file type, quyền và ownership với archive. Có 633 file khớp. Tôi vẫn cần
startup service và checkpoint continuation để kết luận recovery ở tầng ứng dụng.

**Vì sao không bỏ qua symlink lỗi?** Absolute links có thể trỏ ra ngoài restore
root hoặc về đường dẫn máy cũ. Tôi giữ raw archive để bảo toàn evidence và chỉ
bỏ các alias pytest tiện dụng khỏi bản restore; dữ liệu file thật vẫn đối chiếu.

**Vì sao không xóa các bản thử thất bại?** Chúng giải thích scope và lỗi verifier,
giữ khả năng audit/recovery. Dọn disk cần chọn đúng artifact đã tạo và retention
rõ ràng, không dùng prune với volume chưa xác định chủ sở hữu.

## 9. Keywords và tài liệu

Writable layer; anonymous/named volume; quiescent backup; SHA256 manifest;
file-level restore; application-level recovery; archive traversal; checkpoint.
Context7 `/docker/compose` được dùng cho volume/network semantics.
[Docker volumes](https://docs.docker.com/engine/storage/volumes/).

## 10. Tự kiểm tra và bước tiếp theo

Giải thích vì sao volume Kafka rỗng không có nghĩa broker không còn dữ liệu.
Batch tiếp theo vẫn thuộc P1.3: clone-based startup/recreate, volume mapping đúng
prefix archive, healthchecks, config precedence và tách bootstrap/service credentials.
