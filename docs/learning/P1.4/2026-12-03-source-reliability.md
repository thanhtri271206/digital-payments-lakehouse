# P1.4 — Không báo thành công khi nguồn chưa được giao đủ

## 1. Mục tiêu, phạm vi và trạng thái

P1.4 DONE local: producer accounting, strict source loss, required G0 failure và
explicit replay đã được nghiệm thu. [Evidence](../../evidence/P1.4/2026-12-03-source-reliability.md)
có JUnit và JSON thực; [runbook](../../planning/source_reliability.md) có cách chạy.
Không thay dữ liệu deployment, checkpoint gốc hay `.env` trong batch này.

## 2. Nền tảng lý thuyết

`produce()` chỉ enqueue bất đồng bộ. Không có exception không có nghĩa broker đã
lưu message. Callback được phục vụ qua poll/flush; flush trả số message còn chờ,
không phải số đã giao thành công. Vì vậy phải kiểm cả acknowledged count, lỗi
callback và queue remainder. Chỉ kiểm exit hoặc một dòng log delivered là chưa đủ.

Idempotent producer giảm duplicate do retry trong session, không tự làm replay
từ producer mới thành exactly-once. Nếu timeout sau khi broker nhận nhưng trước
khi client biết, outcome không chắc chắn; cần giữ IDs và reconciliation downstream.

## 3. Luồng thực thi

Sinh events → required G0 exports → tùy chọn ghi outbox có fsync → Kafka enqueue
với bounded queue retry → poll callbacks → flush có timeout → đối chiếu total/
enqueued/delivered/failed/pending → thành công hoặc exception. G0 lỗi sẽ chặn Kafka.
Replay đọc chính envelope đã lưu, không chạy lại simulator để sinh timestamps mới.

Bronze đọc Kafka strict. Checkpoint lưu offset đã xử lý; nếu broker không còn
records cần thiết, stream fail thay vì nhảy qua. Test thật consume ba event rồi
xóa chỉ khoảng offset probe chưa consume; resume phải báo mất dữ liệu.

## 4. Code thực tế

- [delivery.py](../../../src/simulator/delivery.py): idempotent producer, all-acks,
  timeout, bounded BufferError retry, accounting và safe DeliveryError. Serialize
  toàn bộ input trước khi tạo producer để lỗi event sau không gửi prefix trước.
- [payment_generator.py](../../../src/simulator/payment_generator.py): gọi publisher
  chung; upload G0 không còn nuốt lỗi; `--event-outbox` exclusive, sau G0/trước Kafka.
- [Bronze reader](../../../src/digital_payments_lakehouse/bronze/ingest_payment_events.py):
  `failOnDataLoss=true`, không thêm chế độ lenient ngầm.
- [Live helper](../../../scripts/accept_source_reliability.py) và
  [container probe](../../../scripts/check_source_reliability.py): broker riêng,
  outage/restart/replay, Spark checkpoint và DeleteRecords chỉ trên topic probe.

## 5. Vấn đề quan sát và quyết định engineering

Trước đây callback lỗi chỉ log, flush remainder bị bỏ qua, delivered count không
đối chiếu total; G0 upload lỗi chỉ warning. Các đường này nay fail rõ ràng.

Nếu enqueue lỗi sau một prefix, vẫn flush prefix để có accounting, nhưng không
resend toàn batch tự động. Nếu queue đầy, chỉ retry event chưa enqueue, tối đa
ba lần. Message timeout 10 giây và flush 15 giây; đây không là SLA tổng cho batch
N bất kỳ. Constructor/timeout không hợp lệ cũng được kiểm bằng tests.

Outbox không được ghi đè. Nếu process ngắt giữa file write thì có thể còn file
không hợp lệ; read/replay phải parse/validate. Artifact này chưa phải một transactional
outbox bảo đảm atomic Kafka và G0; chỉ là cơ sở giữ nguyên envelope để recovery.

## 6. Trade-offs

| Lựa chọn | Lợi ích | Giới hạn |
| --- | --- | --- |
| Strict callback/flush accounting | Không xanh giả khi chỉ giao một phần | Chưa biết mọi outcome sau timeout; cần reconciliation |
| Client idempotence + retry hữu hạn | Chịu lỗi mạng tạm thời, không loop vô hạn | Producer mới có thể duplicate; không gọi exactly-once toàn hệ thống |
| Explicit outbox replay | Giữ event IDs/timestamps thay vì regenerate | Cần private storage, namespace và retention; chưa có manifest P2 hoàn chỉnh |
| Strict Kafka loss | Không che expired/deleted offsets | Operator phải xử lý gap; không khôi phục được dữ liệu chưa từng lưu |

## 7. Kiểm thử và giới hạn

105 unit tests pass, không fail/error/skip; fake producer kiểm partial callbacks,
missing callback, pending flush, flush exception, queue full và prefix failure.
Tests local/G0 failure xác minh Kafka chưa được gọi và outbox chưa tạo.

Docker thật: broker dừng gây failure; restart rồi replay/consume đúng ba IDs;
Spark resume bị từ chối khi offsets cần đọc đã bị xóa. MinIO tạm với credentials
sai làm simulator CLI exit khác 0 và không echo secret. Lint/format pass.
Không cộng counts lịch sử hoặc gọi mock là live broker evidence.

## 8. Phỏng vấn và trả lời mẫu

**Vì sao flush trả 0 vẫn có thể thất bại?** Queue rỗng khi mọi message đã nhận
delivery result, gồm cả result lỗi. Cần failed callbacks=0 và delivered=total,
không chỉ remainder=0. Test mô phỏng một callback lỗi và queue rỗng để chứng minh.

**Tại sao không resend cả batch khi enqueue một message lỗi?** Prefix có thể đã
được broker xác nhận. Resend cả batch tạo duplicate. Tôi drain/count prefix, fail,
giữ outbox và yêu cầu recovery có chủ đích với stable IDs; không tự che ambiguity.

**Bật failOnDataLoss có bảo đảm không bao giờ mất dữ liệu không?** Không. Nó làm
gap khả kiến, không tạo lại records đã hết retention. Nếu còn source, Bronze hoặc
outbox thì chọn replay có lineage/checkpoint rõ ràng; không còn bản nào thì phải
báo gap thay vì reset checkpoint hoặc xuất số liệu final thiếu dữ liệu.

**Nếu seed giống nhau sao không generate lại khi broker phục hồi?** Simulator hiện
vẫn dùng wall clock ở nhiều chỗ, nên seed không bảo đảm timeline/payload giống hệt.
Replay đọc envelope đã giữ, bảo toàn IDs và timestamps. Full deterministic world
và manifest/versioning tiếp tục thuộc P2.

## 9. Keywords và nguồn

Delivery callback; asynchronous enqueue; flush remainder; acknowledgement;
ambiguous outcome; producer idempotence; explicit replay; source retention gap.
Context7 Confluent `/confluentinc/confluent-kafka-python`; Spark 3.5.3 được tra từ
bản gần nhất 3.5.7, runtime không nâng version.
[Confluent Python client](https://github.com/confluentinc/confluent-kafka-python),
[Spark Kafka integration](https://spark.apache.org/docs/3.5.3/structured-streaming-kafka-integration.html).

## 10. Tự kiểm tra và bước tiếp theo

Giải thích trường hợp delivered=1, failed=1, pending=0 với total=2: phải fail.
Tiếp theo P1.5 là compatibility gate của stack mới và model tool cycle; đọc prerequisites,
pins và giới hạn ngân sách trước khi dựng service hoặc dùng external API.
