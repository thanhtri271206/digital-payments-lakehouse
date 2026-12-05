# P1.1 — Khôi phục khả năng kiểm chứng runtime

## 1. Mục tiêu, phạm vi và trạng thái

Batch P1.1 tiếp nối P0: kiểm tra Python, tạo venv từ lockfile, tách dependency
ứng dụng/Spark và kiểm chứng Java 17 cùng Spark 3.5.3/Delta 3.2.0.
Trạng thái: **DONE**; phase P1 vẫn PARTIAL. Smoke offline đã PASS cả BIGINT, UTC,
append, đọc phiên bản 0 và history trên runtime Java 17.0.21.1.
Xem [evidence](../../evidence/P1.1/2026-12-03-runtime-baseline.md) để biết kết quả
cuối cùng và [runbook](../../planning/runtime_baseline.md) để chạy lại.
Không thay pipeline nghiệp vụ, dữ liệu nguồn, volume hoặc checkpoint đang có.

## 2. Nền tảng lý thuyết

Venv chứa interpreter launcher và thư viện, nhưng vẫn có thể phụ thuộc Python
cài trên host. Khi launcher không truy cập được interpreter, chưa thể kết luận
Python đã bị xóa: quyền truy cập và PATH của tiến trình cũng quyết định kết quả.
Trong phiên này, sandbox báo không tìm thấy Python; executor được cấp quyền chạy
được Python 3.12.10 tại cùng vị trí. Vì vậy trạng thái cũ phải được sửa từ evidence.

Lockfile cố định tập phiên bản và hash của dependency Python. Dependency group
cho phép dùng chung lockfile nhưng cài các tập khác nhau: ứng dụng không cần
PySpark, còn container xử lý dữ liệu cần PySpark và Delta. Điều đó giảm việc JVM
và thư viện xử lý dữ liệu ảnh hưởng môi trường ứng dụng.

Python lockfile không khóa Java, hệ điều hành hoặc toàn bộ dependency Maven.
Dockerfile cài rõ Java 17 là một bước; ma trận digest/patch hoàn chỉnh vẫn thuộc
P1.5. Image cũ có Spark/Delta đúng phiên bản nhưng Java 21, cho thấy chỉ kiểm tra
`pip show` không đủ chứng minh runtime tương thích baseline.

## 3. Luồng thực thi và kết quả

`pyproject.toml + uv.lock` → `uv sync --locked` → `.venv-app` → unit/contract tests.
Venv mới đã chạy 50 tests pass, 0 fail, 0 skip. Đây là simulator và contract tests,
không phải regression đầy đủ của Bronze/Silver.

Nhánh Spark: lockfile → venv `/opt/spark-env` trong image Java 17 → tải jar lúc
build → container tạm không mạng → bảng Delta trong `TemporaryDirectory`.
Grain của fixture là một dòng số tiền/thời gian; hai commit tạo phiên bản 0 và 1.
Không có event ID, dedup hoặc exactly-once nghiệp vụ được kiểm chứng ở smoke này.

## 4. Code/config thực tế

- [pyproject.toml](../../../pyproject.toml): group `spark` pin `pyspark==3.5.3`
  và `delta-spark==3.2.0`; dependency ứng dụng trước đó được giữ nguyên.
- [Dockerfile](../../../docker/spark/Dockerfile): Bookworm, `openjdk-17-jre-headless`,
  uv 0.12.3 và `uv sync --locked --no-dev --group spark --no-editable --no-cache`.
  PATH và SPARK_HOME cùng trỏ vào venv Spark. Copy jar bị lỗi sẽ làm build fail.
- [smoke script](../../../scripts/spark_delta_smoke.py): import trực tiếp thư viện
  bắt buộc, không dùng `importorskip`; exception/assertion truyền ra exit khác 0.
  `finally: spark.stop()` đóng Spark khi assertion hoặc thao tác dữ liệu lỗi.

Fixture ghi `2**63 - 1` bằng `LongType`, append dòng giá trị 0, so sánh nội dung,
kiểm tra UTC, đọc `versionAsOf=0` và kiểm tra history có hai commit. Dùng số nguyên
giúp tránh sai số float cho money; đây là kiểm tra lưu trữ, chưa phải reconciliation.

## 5. Vấn đề quan sát và quyết định engineering

1. **Python không chạy trong sandbox:** host probe chạy được cùng venv cũ.
   Không cài lại Python hoặc sửa PATH hệ thống. Tạo venv mới để có evidence tái tạo.
2. **Java bị trôi lên 21:** image `docker-spark:latest` có Java 21.0.13.1.
   Chọn Java 17 đúng baseline; kiểm tra âm đã fail tại assertion phiên bản Java.
3. **Container không mạng lỗi hostname:** lần đầu fail trước khi mở Spark gateway.
   Runbook dùng `--hostname localhost` và `SPARK_LOCAL_IP=127.0.0.1`; lần sau
   đến được assertion Java. Không coi lỗi DNS là bằng chứng assertion Java hoạt động.
4. **Lỗi lệnh kiểm tra:** một Python `-c` bị PowerShell làm mất quote; dùng stdin
   để chạy lại và xác nhận ứng dụng không có PySpark. Ruff format ban đầu fail,
   đã sửa đúng chỗ và chạy lại lint/format thành công.

## 6. Trade-offs và alternatives

| Lựa chọn | Lợi ích | Hạn chế / khi nào chọn khác |
| --- | --- | --- |
| `.venv-app` mới, giữ `.venv` cũ | Không phá môi trường người dùng; kiểm chứng cài mới | Cần chỉ rõ executable/biến môi trường trong runbook |
| Spark trong container Linux | Tránh phụ thuộc Hadoop/Windows; tách JVM | Cần Docker và network lúc build |
| Một lockfile, group Spark riêng | Giữ phiên bản thư viện chung nhất quán | Resolver vẫn phải giải cả group; có thể tách project nếu tương lai xung đột thực sự |
| Smoke local offline | Kiểm chứng JVM/Delta thật, không chạm dữ liệu hiện có | Không chứng minh Kafka, S3A hoặc serving; cần integration riêng |

## 7. Kiểm thử và giới hạn

Kết quả chi tiết, phiên bản, exit code và các lần thử lỗi nằm trong evidence.
50 unit/contract tests mới không cộng với số 55 hoặc 7 trong lịch sử. Smoke là
kiểm tra tích hợp nhỏ, không thay thế regression routing, quarantine hay retry.
CI vẫn có đường exception-to-skip; sửa và failure-injection thuộc P1.2.
Các service chưa được khởi động, migrate hoặc chứng nhận khỏe trong batch này.

## 8. Câu hỏi phỏng vấn và câu trả lời mẫu

### Vì sao có lockfile mà vẫn cần kiểm tra runtime?

Lockfile Python kiểm soát dependency Python, không đảm bảo host thấy interpreter
hoặc JVM đúng major. Trong dự án này host chạy Python 3.12.10 nhưng sandbox không
truy cập được; image Spark cũ lại dùng Java 21. Tôi kiểm tra từng tầng và chạy
ghi/đọc Delta thật trước khi đánh dấu milestone, thay vì chỉ dựa vào manifest.

### Vì sao unit tests pass chưa đủ chứng minh pipeline hoạt động?

Các test simulator/contract kiểm tra logic Python nhưng không mở Spark JVM hay
ghi transaction log. Smoke thêm bằng chứng Spark/Delta và BIGINT/UTC hoạt động.
Cả hai vẫn chưa kiểm chứng source offsets, broker outage, object storage, routing
recovery hoặc quyền người dùng. Tôi báo rõ evidence thuộc tầng nào.

### Anh/chị xử lý lỗi setup trong integration test thế nào?

Integration bắt buộc phải fail khi thiếu dependency hoặc Spark không khởi tạo
được. Smoke import trực tiếp và để lỗi truyền ra exit khác 0. Tôi đã kiểm tra
image Java 21 bị từ chối tại assertion Java. `pytest.skip` chỉ phù hợp điều kiện
thực sự tùy chọn, không phải cách chuyển lỗi setup của gate bắt buộc thành xanh.

### Vì sao không rebuild hoặc reset toàn bộ stack?

Mục tiêu là chứng minh runtime P1.1. Reset volume có thể xóa nguồn và checkpoint,
đồng thời che lỗi recovery. Container smoke chỉ mount script read-only, dùng
bảng local tạm và được loại bỏ sau chạy. Thay đổi persistence phải có kế hoạch
backup/restore và evidence riêng ở P1.3.

## 9. Keywords và tài liệu

- Dependency isolation, lockfile, dependency group, interpreter launcher, PATH.
- JVM compatibility, Delta transaction log, BIGINT, UTC session, versionAsOf.
- Fail-fast setup, negative test, evidence boundary, sandbox visibility.
- [uv dependency groups](https://docs.astral.sh/uv/concepts/projects/dependencies/),
  [uv sync](https://docs.astral.sh/uv/concepts/projects/sync/).
- [Delta quick start v3.2.1](https://github.com/delta-io/delta/blob/v3.2.1/docs/source/quick-start.md):
  Context7 không có 3.2.0 nên cung cấp bản gần nhất 3.2.1; runtime vẫn pin 3.2.0.
- [Docker multi-stage builds](https://docs.docker.com/build/building/multi-stage/),
  [bind mounts](https://docs.docker.com/engine/storage/bind-mounts/).

## 10. Tự kiểm tra và bước tiếp theo

Thử giải thích vì sao kiểm tra Java sai chỉ có giá trị sau khi vượt qua lỗi DNS.
Đối chiếu hai lỗi trong evidence: chúng xảy ra ở hai tầng khác nhau.
Sau khi P1.1 đạt DoD, P1.2 tách unit, Spark integration bắt buộc và external-stack
checks; cố ý làm setup/assertion lỗi để chứng minh CI fail đúng.
