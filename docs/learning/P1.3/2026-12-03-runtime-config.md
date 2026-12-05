# P1.3c — Một hợp đồng cấu hình cho simulator và Spark

## 1. Mục tiêu, phạm vi và trạng thái

Batch này thống nhất connection settings, sửa CLI topic bị hardcode và nghiệm thu
cấu hình lỗi/override. P1.3 tổng thể vẫn PARTIAL: service accounts, bootstrap
injection và adoption vào main deployment chưa hoàn thành.
[Evidence](../../evidence/P1.3/2026-12-03-runtime-config.md) ghi kết quả cuối;
[runbook](../../planning/runtime_configuration.md) mô tả hợp đồng sử dụng.

## 2. Nền tảng lý thuyết

Một giá trị có thể xuất hiện ở CLI, environment và YAML. Nếu mỗi component chọn
nguồn theo cách riêng, simulator có thể ghi một endpoint còn Spark đọc endpoint
khác. Quy tắc chung là explicit override > environment > YAML > default.
Không truyền khác với truyền chuỗi rỗng: `None` dùng tầng dưới, còn rỗng là lỗi.
Điều này tránh identity sai âm thầm rơi về mặc định.

Argparse default cũng là một giá trị. Trước đây `--kafka-topic` mặc định đã có
`payment.events.raw`, khiến YAML topic không bao giờ thắng dù người dùng không
truyền flag. Chuyển default thành `None` giữ được thông tin “chưa chỉ định”.

## 3. Luồng thực thi

File UTF-8 → safe YAML loader → kiểm mapping → resolver chọn từng connection →
simulator attributes hoặc Spark Hadoop S3A settings. Lỗi cấu hình dừng trước I/O,
không tiếp tục bằng default ngoài ý muốn. G0 upload vẫn cần opt-in cũ; chỉ cấu hình
bucket không tự bật publication. Không đổi grain/event keys, checkpoint identity,
simulator seed/timeline hay chính sách source offsets trong batch này.

## 4. Code/config thực tế

[runtime_config.py](../../../src/digital_payments_lakehouse/runtime_config.py)
định nghĩa `load_config`, `resolve_connections` và immutable `Connections`.
Access/secret fields có `repr=False`; lỗi parse dùng thông báo không chứa giá trị
và `raise ... from None` để không echo YAML từ parser exception.

[Simulator](../../../src/simulator/payment_generator.py) dùng resolver, thêm
`connection_overrides` cho Python caller và CLI endpoint/bootstrap overrides.
[Spark factory](../../../src/digital_payments_lakehouse/bronze/ingest_payment_events.py)
dùng cùng resolver. Silver đã gọi factory/loader này nên nhận cùng hợp đồng.
CI mount config read-only thay vì nhúng runtime config vào image.

## 5. Vấn đề và quyết định engineering

Simulator trước đó bỏ qua environment và nuốt lỗi YAML; cả hai đã được sửa.
Không đưa raw parser exception hoặc access identity vào startup log nữa.

Spark `getOrCreate()` có thể trả context cũ, trong khi builder options không đổi
Hadoop configuration đang tồn tại. Factory đọc lại S3A endpoint/access/secret thực;
nếu khác yêu cầu, báo lỗi cần process mới. Không stop context của caller khác.
Test JVM xác minh lỗi này và context cũ vẫn thực hiện được `range().count()`.

Root bootstrap `MINIO_ROOT_*` không tự trở thành service identity. Test xác minh
quy tắc này; chưa tạo service account hoặc tuyên bố phân quyền đã hoàn thành.

## 6. Trade-offs

| Quyết định | Lợi ích | Giới hạn |
| --- | --- | --- |
| Shared resolver độc lập Spark | Unit tests không cần JVM; một precedence contract | Chỉ connection fields, không thay full business-config schema |
| Fail-fast khi file lỗi/thiếu | Không gửi dữ liệu tới default ngoài ý muốn | Caller trước đây dựa vào missing-file fallback phải cấp file hợp lệ |
| Không thêm secret CLI flags | Không khuyến khích ghi secrets vào history | Credentials vẫn cần truyền env/private config/Python API đúng cách |
| Từ chối context cũ sai S3A | Tránh dùng nhầm endpoint/identity | Phải chạy process mới khi đổi identity; không hỗ trợ credential rotation nóng |

## 7. Kiểm thử và giới hạn

Unit suite cuối có 81 pass: precedence sáu trường, empty override, invalid YAML/
mapping, missing file, error/repr không echo sentinel, CLI topic forwarding và
root/service environment boundary. Ca JVM đối chiếu simulator với Hadoop config,
log redaction và stale-context rejection. MinIO tạm với non-default credentials
đã qua S3A/Delta round trip. Regression Spark đầy đủ: 14 pass, không skip;
MinIO external: 1 pass, không skip. Không cộng các lần chạy lịch sử vào số này.

CLI thật được thử với YAML sai (nonzero, không echo giá trị) và dry-run 2 giao dịch
(exit 0, không cần service). Lint/format và cú pháp bước CI được kiểm tra.
Không coi unit/mock là bằng chứng init/simulator/Spark đã dùng scoped service accounts.

## 8. Phỏng vấn và trả lời mẫu

**Vì sao default của argparse có thể phá precedence?** Vì sau parse không còn
phân biệt người dùng truyền flag với default có sẵn. Với topic cũ, giá trị mặc
định luôn thắng YAML. Tôi dùng None cho unspecified và resolve tập trung sau parse.

**Chuỗi rỗng có nên fallback không?** Không trong hợp đồng này: có thể là lỗi
inject secret. Tôi chỉ coi None là unspecified, còn rỗng/whitespace phải báo lỗi
trước I/O để tránh dùng nhầm default identity.

**Hai lần gọi Spark factory khác credentials có an toàn không?** Không thể suy
ra từ builder options. Context cũ có thể vẫn giữ Hadoop settings cũ. Tôi đối chiếu
giá trị thực và từ chối mismatch, yêu cầu process mới; không đóng context bên ngoài.

**Đã redaction thì credentials có an toàn tuyệt đối chưa?** Chưa. Batch này chỉ
loại bỏ disclosure ở error/repr/startup log đã kiểm tra. Giá trị vẫn cần tồn tại
trong memory/Hadoop config để kết nối. Scoped identities và các bề mặt quyền khác
phải được nghiệm thu riêng, không suy ra từ test log redaction.

## 9. Keywords và nguồn

Configuration precedence; sentinel None; fail-fast; immutable settings; redacted
exception; SparkContext reuse; Hadoop S3A identity; bootstrap/service boundary.
Context7: `/yaml/pyyaml`; `/apache/spark` yêu cầu 3.5.3, bản gần nhất 3.5.7 được
trả về. Runtime vẫn Spark 3.5.3; không nâng version.
[PyYAML](https://pyyaml.org/wiki/PyYAMLDocumentation),
[SparkSession builder](https://spark.apache.org/docs/3.5.3/api/python/reference/pyspark.sql/api/pyspark.sql.SparkSession.builder.getOrCreate.html).

## 10. Tự kiểm tra và bước tiếp theo

Giải thích vì sao environment `MINIO_SECRET_KEY=''` không nên dùng YAML secret
thay thế. Tiếp theo vẫn P1.3: tạo identities/policies cho init/simulator/Spark,
truyền root credentials chỉ cho bootstrap, kiểm chứng non-default identity thật
và negative access, rồi adoption persistent deployment đã diễn tập.
