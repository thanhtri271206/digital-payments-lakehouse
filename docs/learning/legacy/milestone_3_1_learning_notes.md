# Milestone 3.1 — Từ Bronze đến dữ liệu có hợp đồng

> Historical checkpoint record. Current scope and execution order are governed by
> [SRS v4.1](../../requirements/srs.md) and the [architecture plan](../../architecture/platform_design.md).
> Earlier continuation instructions and test counts below describe that checkpoint;
> they do not authorize resuming implementation or establish fresh verification.

## 1. Mục tiêu của lần thực thi này

Milestone 2 trả lời: “Có đưa nguyên vẹn message Kafka xuống Delta Lake được không?”
Milestone 3.1 trả lời: “Message đó có đủ điều kiện để downstream sử dụng không,
và nếu nguồn bắt đầu gửi quá nhiều dữ liệu lỗi thì hệ thống xử lý thế nào?”

Phạm vi đã viết code: consumer contract, kiểm tra dữ liệu, quarantine, circuit
breaker, job streaming đọc Bronze và cơ chế ghi lại an toàn khi retry. Chưa làm
dedup theo `event_id`, watermark, late DLQ, history/current-state, STUCK hoặc Gold.
Vì vậy đây là một checkpoint trong Milestone 3, chưa phải hoàn thành Milestone 3.

Plan cho toàn mốc nằm trong [milestone_3_silver_streaming.md](../../archive/milestones/milestone_3_silver_streaming.md).

## 2. Luồng dữ liệu

```mermaid
flowchart TD
    B[Bronze Delta: raw_payload + Kafka metadata] --> R[readStream]
    R --> FB[foreachBatch: DataFrame + batch_id]
    FB --> V[Pydantic strict validation qua Python UDF]
    V --> C[Persist và đếm total / invalid]
    C --> Q[Ghi các dòng lỗi vào quarantine_events]
    Q --> G{total >= 50 và invalid / total > 5%?}
    G -->|Có| F[Raise exception: chưa ghi valid, batch chưa hoàn tất]
    G -->|Không| S[Ghi payment_events_validated]
    S --> K[Spark hoàn tất batch và cập nhật checkpoint]
```

Nếu batch không có dòng lỗi, bước ghi quarantine được bỏ qua. Nếu batch rỗng,
callback kết thúc mà không tạo bảng rỗng. Bảng đích chỉ xuất hiện khi có dòng cần ghi.

Hai đường dẫn mặc định:

- `s3a://silver/quarantine_events`: tương ứng bảng logic `silver_quarantine_events`.
- `s3a://silver/payment_events_validated`: bảng trung gian chứa dữ liệu hợp lệ.

Bảng trung gian **chưa có grain một dòng duy nhất cho mỗi event**: hai bản sao
của cùng event trong Bronze vẫn có thể thành hai dòng ở đây. Không dùng bảng này
để cộng tiền hay công bố GMV trước bước dedup ở 3.2.

## 3. Vì sao Bronze vẫn giữ dữ liệu lỗi?

Bronze là bằng chứng nguồn: giữ `raw_payload`, Kafka topic, partition, offset và
thời điểm nhận. Nếu loại poison record ngay khi ingest, sau này bạn sẽ không thể
giải thích chính xác nguồn đã gửi gì hoặc chạy lại bằng bộ quy tắc mới.

Các trường được extract sẵn ở Bronze chỉ hỗ trợ tra cứu. Silver đọc lại
`raw_payload` bằng contract riêng, tránh coi việc Spark parse ra một giá trị là
bằng chứng rằng record đã hợp lệ về kiểu và nghiệp vụ.

Quarantine giữ nguyên raw payload, metadata Kafka, danh sách `dq_errors`,
`dq_app_id` và `dq_batch_id`. Ví dụ lỗi có dạng `amount_minor:greater_than_equal`.
Log thống kê chỉ in số lượng, không in toàn bộ payload lỗi.

## 4. Vì sao có model mới thay vì dùng PaymentEvent của simulator?

Simulator được thiết kế để cố tình sinh lỗi. Model producer hiện tại cho phép
`event_type` là chuỗi bất kỳ và chưa cấm tiền âm. Nếu dùng cùng model đó làm
consumer validator, chính những lỗi cần phát hiện có thể được chấp nhận.

`SilverPaymentEvent` có ràng buộc nghiêm hơn và tái sử dụng danh sách enum hiện có.
Điều này giữ chung vocabulary cho project nhưng vẫn tách chính sách producer và
consumer. Nếu sau này có nhiều producer độc lập, nên đưa enums vào package contract
chung thay vì để consumer phụ thuộc namespace `simulator`.

Những kiểm tra hiện có:

| Nhóm | Quy tắc |
| --- | --- |
| JSON | Payload phải parse thành object phù hợp model |
| Định danh | Các ID bắt buộc là chuỗi, không null/rỗng/chỉ có khoảng trắng |
| Enum | Lifecycle, channel, method thuộc tập đã khai báo |
| Tiền | Integer nghiêm ngặt, từ 0 đến `2**63 - 1` |
| Thời gian | Timestamp có timezone, chuẩn hóa sang UTC |
| Currency | Ba chữ cái viết hoa; chưa phải kiểm tra toàn bộ danh mục ISO |
| Producer | `producer_version` bắt buộc là chuỗi không rỗng |
| Trường bổ sung | Không chặn record; trường gốc vẫn giữ trong raw payload |

ID được kiểm tra là chuỗi không rỗng, chưa ép định dạng UUID. Code cũng chưa kiểm
tra thứ tự lifecycle, timestamp tương lai hoặc `ingestion_time >= event_time`.
Không tự gán các điều kiện này thành yêu cầu mới trong checkpoint DQ.

## 5. Syntax Python cần hiểu trong contract.py

```python
class SilverPaymentEvent(BaseModel):
    model_config = ConfigDict(strict=True, extra="ignore")
    amount_minor: int = Field(ge=0, le=2**63 - 1)
    status_reason: str | None = None
```

`class ... (BaseModel)` kế thừa chức năng validate của Pydantic.
`amount_minor: int` là type annotation. Python đơn thuần không tự kiểm tra annotation;
ở đây Pydantic đọc annotation để kiểm tra dữ liệu đầu vào.
`ge` là greater than or equal; `le` là less than or equal.
`2**63 - 1` là số nguyên lớn nhất của signed BIGINT.

`strict=True` ngăn các chuyển đổi tiện lợi nhưng nguy hiểm như chuỗi `"100000"`
hoặc số thực `1.0` thành integer. `True` cũng không được chấp nhận làm số tiền.
`str | None` cho phép một chuỗi hoặc null; `= None` cho phép bỏ trường đó.

`extra="ignore"` nghĩa là model chỉ xuất các trường đã biết. Nó không xóa dữ liệu
khỏi Bronze. Đây là khả năng tiếp nhận trường mới ở payload, chưa phải cơ chế
tự thêm cột typed vào Delta bằng `mergeSchema`.

```python
event = SilverPaymentEvent.model_validate_json(raw_payload)
```

Validate trực tiếp từ JSON cho phép Pydantic hiểu timestamp ISO và enum dạng chuỗi
trong JSON strict mode. JSON không có kiểu datetime riêng. Một datetime thiếu
timezone bị `AwareDatetime` từ chối; datetime có `+07:00` được đổi về UTC bằng
`.astimezone(UTC)`. Chi tiết strict JSON-mode được tra từ
[Pydantic JSON parsing](https://docs.pydantic.dev/latest/concepts/json/).

```python
except ValidationError as exc:
    ...
```

Chỉ bắt lỗi dữ liệu dự kiến. Lỗi lập trình hoặc hạ tầng không được biến thành
“dữ liệu xấu”; chúng phải làm job fail để bạn biết có sự cố cần sửa.

`validate_payload()` trả về dict gồm `event` và `errors`. Record tốt có event typed
và mảng lỗi rỗng; record xấu có event null và mã lỗi. Không `collect()` toàn bộ batch
về driver để chạy vòng lặp Python.

## 6. Syntax Spark cần hiểu trong validate_payment_events.py

```python
validate = F.udf(validate_payload, VALIDATION_SCHEMA)
df.withColumn("_validation", validate(F.col("raw_payload")))
```

UDF là user-defined function: Spark đưa giá trị từng dòng sang hàm Python trên
worker. `VALIDATION_SCHEMA` mô tả cấu trúc kết quả để Spark biết kiểu dữ liệu.
`T.LongType()` tương ứng BIGINT. `StructType` là một record có các trường con;
`ArrayType(StringType())` là danh sách chuỗi lỗi.

`F.col()` tham chiếu cột. `withColumn()` tạo DataFrame mới có thêm/thay một cột;
nó không sửa trực tiếp bảng nguồn. `_validation.event.*` mở các trường bên trong
struct thành các cột. `*LINEAGE_COLUMNS` là Python unpacking: truyền từng tên cột
trong list vào `select()`.

```python
classified = classify_bronze(batch_df).persist()
try:
    ...
finally:
    classified.unpersist()
```

Spark thường thực thi lazy: mô tả phép biến đổi trước, tính khi có action như
`count`, aggregation hoặc write. Vì cùng kết quả validation được dùng để đếm rồi
ghi nhiều sink, `persist()` giúp tái sử dụng kết quả đã tính. `finally` bảo đảm
giải phóng cache kể cả khi circuit breaker raise exception.

Python UDF dễ giải thích contract và test riêng, nhưng có chi phí truyền dữ liệu
giữa JVM/Python. Native Spark expressions là phương án đáng cân nhắc khi benchmark
cho thấy UDF gây chậm. Chưa có số đo để khẳng định hiệu năng đạt SLO.

```python
writer = spark.readStream.format("delta").load(source).writeStream
writer.foreachBatch(callback)
```

`readStream` theo dõi dữ liệu mới từ Bronze Delta. Mỗi lần Spark tạo micro-batch,
`foreachBatch` gọi callback với DataFrame hữu hạn và số `batch_id`. Ta có thể đếm,
rẽ nhánh, ghi nhiều bảng và chủ động raise lỗi trong callback này.

`functools.partial` gắn sẵn `target_root`, `app_id`, threshold vào `process_batch`,
để callback còn đúng hai tham số mà Spark cung cấp: DataFrame và batch ID.
`--available-now` xử lý dữ liệu hiện đang có rồi kết thúc; nếu bỏ flag này job
chạy theo processing-time micro-batches, mặc định mỗi 5 giây.

## 7. Circuit breaker: quy tắc và thứ tự ghi

Theo SRS, điều kiện ngắt là **total >= 50 và invalid / total > 0.05**.

| Total | Invalid | Kết quả |
| --- | --- | --- |
| 49 | 49 | Không ngắt vì chưa đủ 50 dòng; toàn bộ được quarantine |
| 50 | 2 | 4%; ghi 48 valid, 2 quarantine |
| 50 | 3 | 6%; giữ 3 quarantine, chưa ghi 47 valid |
| 100 | 5 | Chính xác 5%; cho qua 95 valid |
| 100 | 6 | 6%; ngắt |

Hàm so sánh `Decimal(invalid) > Decimal(str(threshold)) * total` để tránh biên so
sánh phụ thuộc sai số float. Dùng Decimal cho tỷ lệ không thay đổi quy tắc tiền:
`amount_minor` vẫn là integer xuyên suốt.

Quarantine được ghi **trước** exception để còn bằng chứng điều tra. Sau đó callback
fail và Spark không xác nhận hoàn tất batch. Những valid record đang bị giữ vẫn
nằm trong Bronze. Khởi động lại với cùng checkpoint, cùng dữ liệu và cùng threshold
sẽ gặp lại lỗi; circuit breaker không tự sửa dữ liệu nguồn.

Không sửa/xóa Bronze để “cho job chạy”. Cần điều tra lỗi producer/contract, chốt
phương án remediation/replay rồi mới tiếp tục. Checkpoint này chưa xây công cụ
remediation hay phê duyệt ngoại lệ. Việc thay validator trong lúc retry cũng cần
thận trọng vì một sink có thể đã commit theo logic cũ.

## 8. Checkpoint và idempotent write giải quyết hai việc khác nhau

```python
df.write.format("delta").mode("append") \
    .option("txnAppId", app_id) \
    .option("txnVersion", batch_id) \
    .save(path)
```

Checkpoint giúp Spark biết batch/offset nào đã hoàn tất. `foreachBatch` có thể gọi
lại callback nếu lần trước ghi xong một bảng nhưng lỗi trước khi hoàn tất callback.
Vì vậy từng sink cần nhận diện một lần ghi đã commit.

Theo [Delta Lake idempotent foreachBatch writes](https://github.com/delta-io/delta/blob/v3.2.1/docs/source/delta-streaming.md),
cặp `txnAppId` và `txnVersion` cho phép bỏ qua lần ghi trùng. Tài liệu được tra qua
Context7; bản gần nhất được index là 3.2.1, còn runtime dự án dùng 3.2.0.

Ví dụ batch 7 ghi quarantine thành công rồi valid sink lỗi:

1. Restart bằng cùng checkpoint và app ID.
2. Spark gọi lại batch 7.
3. Quarantine nhận lại cùng app ID + version 7 và bỏ qua write đã commit.
4. Valid sink chưa commit nên nhận lần ghi này.
5. Callback hoàn tất và checkpoint tiến lên.

Không có một transaction bao trùm cả hai bảng: trong thời gian lỗi, người đọc có
thể thấy quarantine trước khi valid được ghi. Idempotency ở đây bảo vệ retry theo
batch, chưa loại duplicate event được producer gửi ở các Kafka offset khác nhau.

Giữ nguyên `--app-id` khi restart cùng checkpoint. Nếu reset checkpoint, phải dùng
app ID mới vì batch ID bắt đầu lại từ 0; đó là replay, có thể thêm trùng vào staging.
Không chạy nhiều query writer đồng thời vào cùng các đường dẫn này. Độ bền của
idempotency cũng phụ thuộc retention transaction metadata của Delta.

## 9. Cách chạy trên Docker

Từ thư mục gốc repository, với stack Milestone 2 đã chạy:

```powershell
docker exec dp-spark python3 -m pytest tests/test_silver_contract.py tests/test_silver_validation.py tests/test_simulator.py -q -p no:cacheprovider --basetemp=/tmp/pytest-silver-31

docker exec dp-spark python3 -m digital_payments_lakehouse.silver.validate_payment_events --app-id silver-validation-v1 --available-now
```

Lệnh thứ hai đọc Bronze thực và ghi staging/quarantine vào bucket silver. Chạy lại
cùng câu lệnh để tiếp tục cùng checkpoint. Nếu muốn chạy liên tục, bỏ
`--available-now`; dừng bằng Ctrl+C rồi restart cùng app ID/checkpoint.

Integration tests dùng Delta trên filesystem tạm trong container, không ghi vào
MinIO production. Chúng kiểm tra tỷ lệ đúng ngưỡng, poison lineage, retry, lỗi sink
thứ hai, checkpoint restart, empty batch và batch nhỏ toàn lỗi.

## 10. Bằng chứng và trạng thái nghiệm thu

Đã chạy bằng Docker Desktop trên máy người dùng, container `dp-spark` hiện có:
Spark 3.5.3, Delta Lake 3.2.0, Pydantic 2.14.4.

| Kiểm chứng | Kết quả quan sát |
| --- | --- |
| Contract tests | 38 passed |
| Spark/Delta integration tests | 5 passed |
| Simulator regression tests | 12 passed |
| Tổng lệnh pytest Docker tại mục 9 | `55 passed in 49.92s` |
| Ruff check + format trên các file code/test mới | Passed |
| Job thật đọc Bronze trên MinIO | Batch 0: total=250, invalid=0, exit code 0 |
| Đọc bảng sau lần đầu | Bronze 250 dòng/version 0; validated 250 dòng/version 0 |
| Quarantine trên dữ liệu thật hiện tại | 0 dòng; chưa tạo bảng vì batch không có lỗi |
| Restart bằng cùng checkpoint/app ID | Job kết thúc thành công; không phát sinh batch dữ liệu mới |
| Đọc validated sau restart | Vẫn 250 dòng, Delta version vẫn là 0: không thêm transaction ghi dữ liệu |

Quarantine và circuit-breaker fail path được chứng minh bằng fixture của integration
tests; tập Bronze thực hiện tại chỉ chứng minh happy path. Chưa đo throughput,
freshness SLO hay đối chiếu precision/recall với G0 ở checkpoint này.

Ban đầu terminal sandbox không thấy Docker/Python cài trên host. Sau khi kiểm tra
ngoài sandbox đã tìm thấy Docker Desktop và dùng stack hiện có; không cần dựng
lại container. Trước đó đã chạy 50 contract + simulator tests bằng Python portable.
Runtime portable chỉ nằm trong `.tmp/` được gitignore; không thay thế `.venv`.

Các thay đổi có sẵn trong `docker/docker-compose.yml`, tài liệu Milestone 2 và file
analytics-agent không thuộc lần triển khai 3.1, được giữ nguyên.

## 11. Bài tập để tự kiểm tra hiểu biết

1. Giải thích vì sao 5/100 không fail nhưng 3/50 fail.
2. Nếu quarantine write thành công rồi valid write lỗi, khi retry làm sao tránh
   nhân đôi quarantine? Nếu bỏ `txnVersion` thì chuyện gì có thể xảy ra?
3. Tại sao checkpoint không thay thế dedup theo `event_id`?
4. Timestamp `2026-10-24T00:30:00+07:00` phải có `event_date` UTC là ngày nào?
5. Một trường JSON mới có được typed thành cột Delta mới ngay không? Tìm nó ở đâu?

Đọc theo thứ tự: `contract.py` → `test_silver_contract.py` →
`validate_payment_events.py` → `test_silver_validation.py`.
Sau checkpoint này, tạm dừng để học và xem evidence trước khi triển khai 3.2.

## 12. Bổ sung cơ sở lý thuyết và góc nhìn engineering

Một data contract là ranh giới tin cậy giữa producer và consumer. Kiểu dữ liệu
trong JSON không tự bảo đảm đúng nghĩa nghiệp vụ: `amount_minor` là integer vẫn
có thể âm, timestamp parse được vẫn có thể thiếu timezone. Vì vậy cần phân biệt
syntax validation, type validation, domain validation và cross-record invariants.
Mốc 3.1 mới xử lý các điều kiện trên từng record; uniqueness/lifecycle cần trạng
thái qua nhiều record ở những mốc sau.

Circuit breaker bổ sung lớp bảo vệ ở cấp batch. Quarantine trả lời “record nào
sai?”, còn breaker trả lời “batch này còn đáng tin để publish downstream không?”.
Batch size ảnh hưởng đến xác suất trip: 1/10 lỗi chưa đạt minimum 50, 3/50 thì trip.
Vì thế thay trigger/max-files-per-trigger có thể thay hành vi vận hành, dù validator
không đổi. Chọn 5%/50 ở đây vì SRS đã chốt, chưa phải threshold tối ưu được đo.

Exactly-once effects được xây từ các primitive nhỏ hơn: source có khả năng replay,
checkpoint xác định phần đã hoàn tất, sink nhận diện lần ghi đã commit, và logic
retry quyết định giống nhau. Idempotent write chưa đủ nếu policy hoặc input thay
đổi giữa hai lần retry. Đây là lý do mốc 3.2 bổ sung journal giữ quyết định watermark.

Một poison record có thể quarantine; lỗi hạ tầng/Python worker chết phải làm job
fail. Nếu bắt mọi exception rồi coi là dữ liệu xấu, hệ thống có thể âm thầm loại
toàn bộ dữ liệu khi code/dependency bị lỗi. Cần phân loại lỗi theo khả năng retry
và bên chịu trách nhiệm sửa, không chỉ theo việc có exception hay không.

Các từ khóa để tìm sâu:

| Vấn đề | Từ khóa tìm kiếm |
| --- | --- |
| Thiết kế contract | `schema enforcement vs data quality`, `producer consumer data contracts` |
| Validation strict | `Pydantic strict JSON validation`, `integer money minor units` |
| Breaker và dữ liệu | `data pipeline circuit breaker error budget`, `batch size threshold sampling` |
| Cache và thực thi Spark | `Spark lazy evaluation persist recomputation`, `Python UDF serialization overhead` |
| Replay an toàn | `at least once idempotent sink`, `foreachBatch txnAppId txnVersion` |
| Phân loại lỗi | `poison pill message vs transient infrastructure failure`, `dead letter queue replay strategy` |

Phân tích sâu hơn về watermark, deterministic replay, đa sink và correction nằm
trong [bài học mốc 3.2](milestone_3_2_learning_notes.md).
