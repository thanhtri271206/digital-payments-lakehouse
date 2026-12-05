# P1.5c — dbt, Spark Thrift và chạy lại không sinh trùng

## 1. Mục tiêu, phạm vi và trạng thái

Batch dùng skill de-project-mentor để kiểm chứng đường writer đã chọn:
dbt → Spark Thrift → Delta/HMS → Trino. Các lần chạy và số kiểm tra cuối cùng nằm
trong [bằng chứng](../../evidence/P1.5/2026-12-04-dbt-writer.md).
Đây là model tương thích nhỏ; P1.5 và P1 chưa hoàn thành toàn bộ.

## 2. Nền tảng lý thuyết

dbt biên dịch SQL và điều phối materialization/test; Spark mới thực thi truy vấn
và ghi Delta. Thrift là giao thức kết nối SQL, không tự tạo tính idempotent.
HMS lưu metadata để hai engine tìm cùng bảng; PostgreSQL không chứa các dòng Delta.
Trino kiểm tra khả năng đọc sản phẩm Spark/dbt, không trở thành writer thay Spark.

`unique_key=id` giúp MERGE ghép đúng dòng đã có. Nó không tự loại mọi bản ghi trùng
trong source. Model dùng row_number chọn revision mới nhất trước MERGE; replay
giống hệt nhau còn một dòng. Với revision bằng nhau nhưng payload mâu thuẫn, fixture
chưa định nghĩa cách giải quyết; không được suy diễn đây là model tài chính hoàn chỉnh.

## 3. Luồng thực thi và kết quả

Khởi động lại bốn service catalog có sẵn → tạo bucket/schema riêng → Thrift bind
IP mạng writer → dbt tạo incremental Delta model → Spark đăng ký HMS → Trino đọc
cùng bảng. Chạy lại cùng input; thêm revision mới cho ID 2 và hai bản giống hệt
ID 3; chạy lại sau lỗi SQL, outage và thay container.

Hai dòng đầu có ID 1 với BIGINT tối đa và ID 2 với amount 5. Sau cập nhật, source
có 5 dòng/3 ID; target có đúng 3 dòng, ID 2 revision 2 amount 0 và ID 3 amount 100.
Thời gian dùng UTC cố định. Logical rows không đổi khi retry; số commit Delta có
thể tăng do MERGE mới, nên không đồng nhất idempotence với “không có commit”.

## 4. Code/config thực tế

- [Model](../../../dbt/models/payments.sql): incremental/merge, unique_key id,
  file_format delta; CTE ranked loại replay trước bước ghép.
- [Profile](../../../dbt/profiles.yml): PyHive Thrift, threads 1, timeout/retry hữu hạn,
  UTC; schema lấy từ namespace mỗi attempt.
- [Thrift launcher](../../../scripts/start_thrift.py): chạy class HiveThriftServer2
  có sẵn trong image Spark; ghi properties chứa credential vào file tạm mode 0600.
- [Compose](../../../docker/compose.dbt.yml): writer có hai mạng nhưng chỉ bind SQL
  trên mạng writer; không publish port. dbt chỉ ở mạng writer.
- [Acceptance runner](../../../scripts/accept_dbt_writer.py): kiểm tra pin/hash,
  đọc artifact dbt, kiểm tra compiled MERGE, so dữ liệu qua hai engine và giữ bằng
  chứng lỗi. `validate_dbt_results()` yêu cầu đúng một model success và năm test pass.
- [Fixture commands](../../../scripts/dbt_fixture.py): tạo input, thêm correction/replay,
  đọc rows/Delta version/source count qua Thrift thật.
- [Unit tests](../../../tests/unit/test_dbt_acceptance.py): artifact thiếu test, trùng
  node, skip/error/warn hoặc status sai loại resource đều không được nghiệm thu.

## 5. Quan sát và quyết định engineering

Không cần start-thriftserver.sh mới: bản PySpark cài từ package có JAR Thrift nhưng
không có script sbin đó. Launcher dùng spark-submit và class có sẵn. Giữ Java 17,
Spark 3.5.3/Delta 3.2.0; dependency dbt tách vào tools/dbt thay vì đổi root venv.

Model chạy lại được chỉ là một phần bằng chứng. Runner còn kiểm tra config và SQL
MERGE biên dịch, số dòng source/replay, đúng nguyên nhân SQL lỗi, đúng lỗi kết nối,
commit không đổi khi lỗi và reader vẫn hoạt động trong outage. Review lượt đầu
đã dẫn tới các guard này; lượt cuối chạy lại source bàn giao, không cộng điểm các lượt.

## 6. Trade-offs và alternatives

| Quyết định | Lợi ích | Giới hạn / hướng thay thế |
| --- | --- | --- |
| Dùng lại PG/HMS/MinIO/Trino fixture | Ít service mới, chứng minh shared metadata thật | Chỉ khởi động khi project đang dừng để tránh tác động phiên khác |
| Thrift riêng với image Spark đã có | Giữ writer cách ly; không thay container cũ chưa phù hợp cấu hình | Thêm một service; cần tích hợp deployment chính sau các gate |
| NOSASL trong mạng writer riêng | Nhỏ, kiểm chứng giao thức và chuyển đổi | Không có user auth; tuyệt đối không coi là endpoint consumer |
| Full-source MERGE trên fixture nhỏ | Dễ kiểm chứng correction và replay | Tốn chi phí khi dữ liệu lớn; tối ưu incremental window cần bằng chứng sau |

## 7. Kiểm thử và giới hạn

Các kịch bản thực chạy: initial build; same-input rerun; correction + replay;
missing-column SQL; writer stop; Trino read khi writer ngừng; replace writer;
metadata/commit readback và recovered build. Mỗi build thành công phải có đủ
một model và năm data tests, không skip. Unit/static và tổng runtime checks được
ghi riêng trong [evidence](../../evidence/P1.5/2026-12-04-dbt-writer.md).

Lượt cuối đạt 32 assertions Docker; bốn build đều có model success + năm test pass.
Unit regression đạt 119/119 trong 2,18 giây, không skip/error/fail; Ruff đạt,
43 file đúng format. Lỗi SQL exit 1 và outage exit 2 là failure injection có assertion
đúng nguyên nhân, không tính thành các build thành công hay test bị bỏ qua.
Hai phép thử preflight riêng cố tình đổi candidate image ID và thêm byte vào
Dockerfile đều bị từ chối trước startup. Source được phục hồi đúng từng byte,
hash khớp lượt nghiệm thu; các phép thử này không cộng vào 32 assertions tích hợp.

Probe dùng chung network namespace của Trino thật và không nối được cả hai IP
Thrift; dbt ở mạng writer vẫn chạy được. Đây là kiểm chứng ranh giới network,
không phải xác thực NOSASL hoặc miễn nhiễm trước operator có quyền Docker admin.
Reader là administrative fixture; Superset delegation vẫn chưa được kiểm chứng.
Chưa đo hiệu năng full stack, concurrent writers, crash giữa commit hay dữ liệu tài
chính thật; `.env` không đổi và chưa gọi model API.

## 8. Câu hỏi phỏng vấn và câu trả lời mẫu

### Có unique_key thì đã chắc chắn không trùng chưa?

**Trả lời:** Chưa. unique_key là điều kiện ghép, không phải ràng buộc primary key
vật lý tự kiểm tra mọi source. Em loại replay trước MERGE và chạy unique/not-null
tests. Bài thực tế có 5 dòng source nhưng chỉ 3 ID đích, rồi chạy lại và thay container.
Payload xung đột cùng revision cần policy/validation riêng ở product phase.

### Vì sao không chạy thẳng vào container hiện có?

**Trả lời:** Em dùng lại bốn container backend. Container Thrift mới cần mount,
network và cấu hình bind khác để giữ đường ghi ngoài tầm consumer. Sửa trực tiếp
container cũ dễ tạo trạng thái thủ công không tái lập và chạm checkpoint/source.
Sau nghiệm thu sẽ tích hợp Compose/deployment chính có kiểm thử hồi quy; container
test tách biệt không thay thế gate vận hành end-to-end.

### Chứng minh retry và recovery bằng cách nào?

**Trả lời:** Em so đúng tiền BIGINT, timestamp UTC và ID qua Spark/Trino sau mỗi
build; giữ snapshot Delta version trước failure. SQL sai phải báo UNRESOLVED_COLUMN
và không đổi commit. Writer outage phải báo TTransportException, reader vẫn đọc được.
Thay container rồi kiểm tra metadata/commit còn nguyên trước recovered MERGE.

### Khi dbt báo exit 0 thì có thể nghiệm thu luôn không?

**Trả lời:** Không. Em đọc run_results và manifest, yêu cầu đúng model/test count,
status theo resource type, không skip và config incremental/merge. Sau đó đọc dữ
liệu thật qua serving engine. Unit test cố tình đưa artifact thiếu hoặc sai status
để chứng minh validator không biến kết quả không đầy đủ thành PASS.

## 9. Keywords và tài liệu

- Incremental materialization, MERGE, unique key, replay, revision, logical idempotence.
- Spark Thrift Server, PyHive, NOSASL, network binding, Hive Metastore, Delta commit.
- dbt manifest/run_results, negative testing, restart vs container replacement.
- Context7: `/apache/spark` không có 3.5.3, phục vụ tài liệu gần nhất 3.5.7;
  `/dbt-labs/docs.getdbt.com` không có mục 1.10 được hỏi ban đầu, phục vụ current.
  Cấu hình thực chạy trên Spark 3.5.3, dbt-core 1.12.8 và adapter 1.11.1 đã khóa.
- Truy cập trực tiếp trang 3.5.3 và source tag qua web tool không khả dụng trong
  session; dùng bản 3.5.7 do Context7 trả về và kiểm chứng bằng runtime 3.5.3.
- [Spark Thrift docs source 3.5.7](https://github.com/apache/spark/blob/v3.5.7/docs/sql-distributed-sql-engine.md),
  [dbt Spark setup](https://docs.getdbt.com/docs/core/connect-data-platform/spark-setup),
  [Spark model configs](https://docs.getdbt.com/reference/resource-configs/spark-configs),
  [adapter source](https://github.com/dbt-labs/dbt-spark).

## 10. Tự kiểm tra và bước tiếp theo

Tự giải thích tại sao writer có hai network nhưng chỉ bind một IP; vì sao không
publish port chưa đủ nếu consumer vẫn cùng mạng và server nghe mọi interface.
Nếu tái chạy, dùng output mới; không xóa attempt hoặc chỉnh checkpoint để đạt PASS.

Tiếp theo: Superset chuyển viewer identity xuống Trino và có audit tương ứng,
Django auth skeleton, Google free model/tool/quota và freeze toàn bộ stack/tài nguyên.
P1.5 chưa DONE trước khi các gate đó đạt.
