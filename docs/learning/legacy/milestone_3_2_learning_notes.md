# Milestone 3.2 — Deduplication, watermark và đường phục hồi late events

> Historical checkpoint record. Current scope and execution order are governed by
> [SRS v4.1](../../requirements/srs.md) and the [architecture plan](../../architecture/platform_design.md).
> Earlier continuation instructions and test counts below describe that checkpoint;
> they do not authorize resuming implementation or establish fresh verification.

## 1. Bài toán engineering đang giải quyết

Sau 3.1, mỗi dòng trong staging hợp lệ về contract nhưng chưa chắc là một event
mới. Producer có thể gửi lại event ở offset khác. Event cũ có thể đến sau event
mới. Job có thể sập sau khi đã ghi một bảng nhưng chưa ghi bảng còn lại.

Mốc này xây dựng ba đảm bảo có phạm vi rõ ràng:

1. History có một dòng cho mỗi `event_id`, với điều kiện một writer và không sửa
   bảng bằng công cụ ngoài pipeline.
2. Event được đánh giá quá trễ có đường vào DLQ có lineage, rồi được batch correction
   đưa vào history nếu chưa có. Không loại ngầm vì watermark.
3. Retry một micro-batch dùng lại quyết định watermark và policy đã lưu.

Chưa xây current lifecycle, STUCK, Gold hay scheduler. Correction trong mốc này
chỉ hoàn thiện event history. Nó chưa sửa các aggregate/current-state sẽ xây sau.
Plan trước thực thi: [milestone_3_2_execution_plan.md](../../archive/milestones/milestone_3_2_execution_plan.md).

## 2. Cơ sở lý thuyết: event time, ingestion time, processing time

Giả sử một event có:

```text
event_time       = 10:00:00   lúc nghiệp vụ xảy ra
ingestion_time   = 10:00:03   thời điểm nguồn ghi nhận gửi/nhận vào platform
processing_time  = 10:15:00   thời điểm Spark xử lý sau một lần outage
```

Source lateness là 3 giây. Nó không trở thành 15 phút chỉ vì Spark xử lý backlog.
Freshness quan sát khi phục vụ báo cáo có thể rất xấu trong lúc catch-up, nhưng
điều đó không đồng nghĩa record sai hoặc bị mất quyền tham gia history.

Trong simulator hiện tại, `ingestion_time` là timestamp nguồn giả lập; nó chưa
được chứng minh đồng nhất với thời điểm Kafka thực sự tiếp nhận. Có thêm
`kafka_timestamp` và `ingested_at_bronze` để điều tra từng chặng. Khi kết nối nguồn
thực, cần xác định rõ bên nào sở hữu từng timestamp và clock có đáng tin hay không.

**Từ khóa:** `event time vs processing time`, `source lateness vs pipeline lag`,
`clock skew distributed systems`, `Kafka CreateTime LogAppendTime`.

## 3. Watermark là một giả định về tiến triển dữ liệu

Một luồng không sắp xếp hoàn hảo có thể tiếp tục nhận dữ liệu cũ vô hạn. Nếu giữ
mọi trạng thái trong RAM vô hạn, stateful aggregation/dedup sẽ tăng mãi. Watermark
là ranh giới để hệ thống quyết định khi nào có thể kết thúc/chuyển xử lý dữ liệu cũ.
Nó không chứng minh rằng sẽ không bao giờ còn event cũ xuất hiện.

Trong Spark, khái niệm thường dùng là:

```text
watermark ≈ maximum observed event time - allowed lateness
```

Watermark được cập nhật qua các trigger; nó không chỉ là phép trừ hai timestamp
trên từng dòng. Khi nguồn im lặng, event time mới không xuất hiện để đẩy watermark
tiến lên. Native operator có các semantic guarantee riêng; không nên tự giả định
mọi event ngoài 120 giây đều chắc chắn bị drop theo đúng một biên đơn giản.
Tham khảo [Spark Structured Streaming guide](https://github.com/apache/spark/blob/v3.5.7/docs/structured-streaming-programming-guide.md).

Trong project có thêm kỳ vọng từ G0: `LATE_LONG` được tạo bằng cách đặt
`event_time` lùi hơn 120 giây so với `ingestion_time`. Kỳ vọng đó vẫn phải được
thực thi ngay cả khi đây là batch đầu tiên, chưa có watermark trước đó.

**Từ khóa:** `stream processing watermark heuristic`, `out of order event time`,
`Spark watermark one sided guarantee`, `idle source watermark progression`.

## 4. Quy tắc routing cụ thể đã triển khai

Đặt `D = 120s`, `M` là event time lớn nhất của các event đủ điều kiện đã đi qua
các batch hoàn tất. Watermark trước batch tiếp theo là `W = M - D`.

| Điều kiện theo thứ tự | Nhánh |
| --- | --- |
| `ingestion_time - event_time > D` | DLQ, `SOURCE_LATENESS` |
| Không thuộc dòng trên, nhưng `event_time < W` | DLQ, `BEHIND_WATERMARK` |
| Còn lại | Nhánh online/history |

Batch đầu chưa có W, nên chỉ áp dụng source lateness. Tất cả event trong cùng
batch dùng **cùng W trước batch**. Max của batch hiện tại chỉ có tác dụng với batch
sau khi batch hiện tại hoàn tất. Max cũ luôn được giữ nếu batch sau chỉ có event cũ.

Ví dụ batch 0 đã nhận event time lớn nhất 10:05:00: W cho batch 1 là 10:03:00.
Event 10:03:00 được nhận nếu source lateness không vượt 120s; event 10:02:59 có
source lateness 1s vẫn vào DLQ với lý do `BEHIND_WATERMARK`.

Biên bằng đúng 120s/W được chấp nhận theo policy tường minh của project. Đây là
application-level contract, không phải tuyên bố rằng Spark native dedup có cùng
biên. Nếu thay đổi kích thước micro-batch, routing quanh watermark có thể thay đổi;
kết quả đầy đủ sau correction phải giữ cùng tập `event_id` hợp lệ.

**Từ khóa:** `micro batch boundary determinism`, `bootstrap watermark initial snapshot`,
`late data side output`, `event time completeness vs latency`.

## 5. Vì sao không chỉ gọi withWatermark và dropDuplicates?

Native API để tham khảo là:

```python
stream.withWatermark("event_time", "2 minutes") \
    .dropDuplicatesWithinWatermark(["event_id"])
```

API này hữu ích khi muốn bounded native state và chấp nhận chính sách late-data
của operator. Tuy nhiên, sau khi record bị drop ở operator, callback downstream
không còn record đó để ghi vào DLQ. Chỉ nhìn row count output không đủ chứng minh
không mất dữ liệu nghiệp vụ.

Ở đây chọn `foreachBatch` + journal Delta + insert-only MERGE. Quyết định cho phép
quan sát và tái lập từng nhánh; đổi lại history là chỉ mục dedup bền vững với chi
phí quét/merge tăng theo dữ liệu. **Không có state eviction giới hạn RAM kiểu
native dedup trong implementation này.** Đây là giới hạn còn lại cho benchmark,
không phải đã chứng minh state-store scalability.

Một hướng nâng cấp là native state cho fast path, cộng một durable reconciliation
path dựa trên Bronze/history để thu hồi mọi record native path chưa nhận. Cần
chứng minh tính nhất quán của cả hai đường trước khi đổi kiến trúc.

**Từ khóa:** `dropDuplicatesWithinWatermark state eviction`, `Spark state store RocksDB`,
`streaming deduplication durable index`, `fast path slow path reconciliation`.

## 6. Cơ sở lý thuyết: identity, grain và idempotency

Ba loại identity phục vụ ba câu hỏi khác nhau:

| Identity | Câu hỏi |
| --- | --- |
| Kafka topic + partition + offset | Đã nhận delivery vật lý này chưa? |
| `event_id` | Đã lưu sự kiện nghiệp vụ này chưa? |
| `transaction_id` | Các event nào thuộc cùng một vòng đời giao dịch? |

History dùng `event_id`. DLQ giữ từng delivery theo Kafka coordinates để audit.
Một transaction có thể có INITIATED, PROCESSING, COMPLETED và nhiều event khác,
mỗi event có `event_id` riêng. Dedup theo `transaction_id` ở history sẽ xóa mất
lịch sử hợp lệ. Cũng không được cộng `amount_minor` của mọi history row để tính
GMV: cùng một số tiền có thể hiện diện trên nhiều event của một transaction.

Idempotency có thể viết bằng tính chất `f(f(state, input), input) = f(state, input)`.
Chạy lại cùng input không làm thay đổi kết quả nghiệp vụ lần thứ hai. Điều này
không có nghĩa callback chỉ chạy một lần, hoặc hạ tầng không bao giờ gửi trùng.

**Từ khóa:** `idempotent consumer pattern`, `business key vs transport identity`,
`at least once exactly once effects`, `event sourcing aggregate identity`.

## 7. MERGE và bẫy duplicate trong source

```python
target.alias("t").merge(source.alias("s"), "t.event_id = s.event_id") \
    .whenNotMatchedInsertAll().execute()
```

Chỉ insert khi ID chưa có trong target. Không có nhánh update nên retransmission
không ghi đè nội dung lịch sử. Nhưng source có hai dòng ID mới giống nhau thì
MERGE không tự biến chúng thành một dòng. Phải dedup source trước, theo
[Delta MERGE deduplication](https://github.com/delta-io/delta/blob/v3.2.1/docs/source/delta-update.md).

Code dùng `Window.partitionBy(*keys).orderBy(...)` rồi `row_number() == 1` để chọn
representative theo ingestion time và Kafka lineage. `dropDuplicates()` đơn thuần
không diễn đạt quy tắc chọn representative khi các metadata khác nhau.

Nếu cùng ID có business payload khác nhau, chọn bất kỳ một dòng sẽ che giấu lỗi.
Code tạo SHA-256 fingerprint trên các trường nghiệp vụ typed và fail nếu phát
hiện conflict trong input hoặc với history. `ingestion_time` và `producer_version`
được loại khỏi fingerprint vì retransmission có thể đổi các giá trị đó.

Fingerprint không phải xác thực chữ ký producer. Việc thêm cột nghiệp vụ vào
contract sau này cũng có thể làm thay đổi fingerprint; cần version hóa/migration
chứ không tự sửa model rồi replay lịch sử. Conflict với dữ liệu chỉ đang ở DLQ có
thể được phát hiện ở bước correction, khi so với history mới nhất.

**Từ khóa:** `Delta MERGE source deduplication`, `deterministic survivor selection`,
`event id collision payload conflict`, `canonical payload hashing schema evolution`.

## 8. Bài toán khó: retry phải giữ nguyên quyết định

Giả sử watermark trước batch là 10:03:00. Batch có event A lúc 10:03:20 và event B
lúc 10:10:00. Nếu cập nhật max của batch ngay rồi retry dùng W mới 10:08:00, event A
có thể đổi từ online sang DLQ dù input không đổi.

Đó là lỗi **nondeterministic retry**. Sink idempotent riêng lẻ chưa đủ sửa lỗi này:
lần trước một bảng có thể đã commit theo quyết định cũ.

`event_routing_batches` là journal ứng dụng:

```mermaid
stateDiagram-v2
    [*] --> PREPARED: lưu input identity + policy + watermark_before + max_event_after
    PREPARED --> PREPARED: lỗi sink / restart, dùng lại watermark_before
    PREPARED --> COMPLETED: DLQ và history đã ghi xong
    COMPLETED --> [*]: batch tiếp theo được dùng max_event_after
```

Journal được lưu trước các sink dữ liệu. Batch mới bị từ chối nếu vẫn có batch
PREPARED. Policy 120s không được đổi giữa lineage; app ID khác không được ghi chung
journal. Input count và tổng row hashes giúp phát hiện input retry vô tình thay đổi;
đây là kiểm tra accidental drift, không phải chứng minh cryptographic không thể giả mạo.

Quan trọng: PREPARED/COMPLETED là **application commit protocol**, chưa phải
distributed transaction hoặc two-phase commit có coordinator phục hồi tổng quát.
Một reader có thể thấy DLQ trước history. Reader cần completeness semantics riêng
nếu muốn đọc kết quả của nhiều bảng như một đơn vị nghiệp vụ.

**Từ khóa:** `deterministic replay`, `write ahead log application journal`,
`multi sink consistency foreachBatch`, `commit marker pattern`, `two phase commit vs saga`.

## 9. Correction và tính hội tụ

Correction đọc các DLQ row có `correction_applied = false`, kiểm tra conflict,
dedup theo event ID rồi MERGE các event thiếu vào history. Sau đó mới đánh dấu
delivery đã xử lý trong DLQ.

Nếu history commit xong nhưng DLQ acknowledgement lỗi, retry vẫn thấy pending
row. MERGE gặp event ID có sẵn và không insert thêm; sau đó acknowledgement có
thể hoàn tất. Nếu làm ngược thứ tự, có thể đánh dấu “đã xử lý” trước khi dữ liệu
thực sự xuất hiện trong history.

Hai delivery trùng của một late event có thể được đánh dấu corrected, nhưng
history chỉ tăng một event. Hàm trả về **số delivery acknowledged**, không phải
số event mới insert. Khi late event đã tồn tại ở history từ fast path, correction
không đổi `is_late_correction` của dòng cũ.

Trong điều kiện không có ID conflict, full history sau correction phải bằng tập
distinct event IDs hợp lệ từ staging. Đây là invariant kiểm thử tốt hơn việc chỉ
assert một số row count cố định: nó phát hiện cả mất event và dư event sai ID.

**Từ khóa:** `idempotent backfill`, `eventual consistency convergence`,
`acknowledge after durable commit`, `set based data reconciliation`.

## 10. Failure modes và giới hạn cần tự bảo vệ

| Failure mode | Cách xử lý hiện tại / giới hạn |
| --- | --- |
| DLQ commit xong, history lỗi | Journal còn PREPARED, retry W cũ; MERGE DLQ tránh nhân đôi delivery |
| History commit xong, journal chưa COMPLETED | Retry các MERGE; chỉ đánh dấu hoàn tất cuối cùng |
| Correction insert xong, acknowledgement lỗi | Retry history MERGE rồi mark DLQ |
| Payload đổi nhưng dùng lại event ID | Fail, giữ staging/Bronze để điều tra; chưa có conflict-remediation UI |
| Nguồn im lặng | W không tự tăng theo giờ hệ thống |
| Outage dài rồi catch-up | Không dùng `current_timestamp - event_time` để kết luận late |
| Clock nguồn chạy quá xa tương lai | Có thể đẩy max/W sai; cần policy clock-skew và cảnh báo ở bước sau |
| Replay/reset checkpoint | Dùng workflow/root riêng; reset checkpoint nhưng giữ app ID cũ không được coi là restart |
| Hai writer cùng ghi history/journal | Chưa có distributed lock; chỉ hỗ trợ một writer, kể cả correction |
| Quét history/journal lớn | Chưa benchmark; cân nhắc clustering/index/state strategy sau khi đo |
| Kafka topic bị xóa rồi tạo lại và offsets tái sử dụng | Delivery key hiện tại chưa có source epoch/topic UUID; cần bổ sung khi vận hành tình huống này |

Delta MERGE không tạo UNIQUE constraint kiểu OLTP. Đảm bảo uniqueness của pipeline
dựa trên source dedup, single-writer và insert-only merge; không áp dụng nếu một
người khác append trực tiếp vào history.

**Từ khóa:** `watermark poisoning future timestamps`, `Delta optimistic concurrency control`,
`single writer invariant object storage`, `Kafka topic recreation offset reuse`,
`Delta merge data skipping partition pruning`.

## 11. Syntax cần đọc được trong code

- `F.lit(watermark).cast("timestamp")`: tạo cột hằng có kiểu timestamp, cùng giá trị
  cho mọi record của batch; khác với tính timestamp hiện tại theo đồng hồ xử lý.
- `F.when(condition, value).otherwise(...)`: xây biểu thức rẽ nhánh trên executor.
- `Window.partitionBy(*keys)`: gom các dòng cùng dedup key; `*` mở list tên cột.
- `whenNotMatchedInsertAll()`: chỉ insert; không update bản ghi đã tồn tại.
- `.persist()` / `.unpersist()` trong `finally`: tái dùng kết quả tính và giải phóng
  cache kể cả khi job raise exception. Cache không phải durable checkpoint.
- `.first()` ở prepare chỉ lấy một dòng aggregate/control về driver; không kéo toàn
  bộ event stream về Python driver.
- `partial(process_batch, ...)`: bind cấu hình để callback còn hai tham số Spark cấp.
- `timedelta(seconds=120)`: khoảng thời gian, dùng để trừ max event time ra W.

Source chính: `src/digital_payments_lakehouse/silver/deduplicate_payment_events.py`.
Test chính: `tests/test_silver_event_routing.py`.

### Quan sát engineering thực tế: quá nhiều shuffle partitions

Lần smoke run đầu trên MinIO dùng Spark mặc định 200 shuffle partitions cho chỉ
250 input rows. Log có cảnh báo Parquet writer memory allocation vượt 95% heap
và nhiều task rất nhỏ. Job vẫn hoàn tất, nhưng đây là dấu hiệu overhead và nguy cơ
small files, không phải bằng chứng cần thêm RAM ngay lập tức.

Đã đặt `silver_processing.shuffle_partitions: 4` trong config làm mặc định cho
query routing mới và batch correction. Số 4 là điểm bắt đầu phù hợp local workload
nhỏ, chưa phải giá trị tối ưu đã benchmark.

Khi restart query MinIO đã có checkpoint, Spark thực tế log:

```text
Updating the value of conf 'spark.sql.shuffle.partitions' in current session from '4' to '200'.
```

Vì vậy không được kết luận query hiện tại đã chuyển sang 4 chỉ vì sửa YAML.
Checkpoint có thể khôi phục cấu hình gắn với recovery semantics; native stateful
operators đặc biệt phụ thuộc số partition của state. Lần này giữ nguyên checkpoint
và dữ liệu, không sửa file checkpoint hay reset để ép config. Việc chuyển query
hiện có sang cấu hình khác cần một replay/migration riêng có kiểm chứng. Xem
[Spark recovery/configuration notes](https://github.com/apache/spark/blob/v3.5.7/docs/structured-streaming-programming-guide.md).

Các file tạo từ lần chạy đầu cũng được giữ nguyên; đổi số partition cho query mới
không tự compact file cũ. Maintenance/benchmark vẫn là công việc riêng theo SRS.

**Từ khóa:** `Spark shuffle partitions small workload`, `Parquet writer memory row group`,
`Delta small files micro batch`, `AQE streaming foreachBatch`,
`OffsetSeqMetadata restored SQLConf`, `Structured Streaming checkpoint configuration compatibility`.

## 12. Chạy và quan sát

Từ repo root, sau khi job 3.1 đã tạo validated staging:

```powershell
docker exec dp-spark python3 -m pytest tests/test_silver_event_routing.py -q -p no:cacheprovider --basetemp=/tmp/pytest-silver-32

docker exec dp-spark python3 -m digital_payments_lakehouse.silver.deduplicate_payment_events --app-id silver-routing-v1 --available-now

# Sau khi stream dừng, chạy correction riêng; không chạy hai writer đồng thời.
docker exec dp-spark python3 -m digital_payments_lakehouse.silver.deduplicate_payment_events --correct-late
```

Đường dẫn mặc định:

- Source: `s3a://silver/payment_events_validated`.
- History: `s3a://silver/payment_events_history`, partition theo `event_date` UTC.
- DLQ: `s3a://silver/late_events_dlq`; bảng chỉ được tạo khi có late delivery.
- Journal: `s3a://silver/event_routing_batches`.
- Checkpoint Spark: `s3a://checkpoints/silver_payment_events_routing`.

Tách checkpoint 3.2 khỏi checkpoint 3.1 vì đây là query khác. Cả hai đọc source
append-only; không bật `ignoreChanges` để che giấu update/delete của nguồn.
Nếu thay đổi contract/source behavior, cần thiết kế migration/replay có chủ đích.

## 13. Evidence

Đã kiểm chứng trên Docker `dp-spark`, Spark 3.5.3 + Delta 3.2.0:

| Kiểm chứng | Kết quả quan sát |
| --- | --- |
| Bộ routing/correction mới | `7 passed in 115.31s` |
| Chạy lại ca vừa bổ sung policy drift + toàn bộ 55 regression tests 3.1/simulator | `56 passed in 95.19s` |
| Tổng số test khác nhau đã chạy | 62 (một test routing được chạy lại trong lệnh thứ hai) |
| G0 forced scenarios | NONE, DUPLICATE, OUT_OF_ORDER, LATE_SHORT, LATE_LONG: tập transaction late khớp G0, precision/recall = 1 trên fixture này |
| Sau correction trong G0 test | Tập history event IDs bằng tập distinct input IDs; không thiếu và không nhân đôi |
| Fault injection | Qua lỗi sau DLQ/before history và sau history/before correction acknowledgement; retry không nhân đôi |
| Job thật đọc validated staging trên MinIO | Batch 0: input=250, late_deliveries=0, max_event=2026-12-01 15:26:19.118177 UTC |
| History thật sau restart | 250 dòng, 250 event IDs duy nhất; Delta version vẫn bằng 0 |
| So sánh ID thật | Không có distinct staging event ID nào thiếu trong history |
| Journal thật | 1 dòng, state COMPLETED; restart không thêm batch dữ liệu |
| Partition history | `event_date` |
| Correction CLI trên MinIO hiện tại | Exit code 0; không có DLQ vì tập dữ liệu thực này không chứa late event |
| Ruff check/format và git diff whitespace check | Passed trên phạm vi thay đổi |

Trong một lần startup/restart, log có exception heartbeat/BlockManager nội bộ
Spark; tiến trình vẫn hoàn tất exit code 0 và assertions đọc MinIO đều đạt. Nguyên
nhân chưa được xác định; đây chưa phải bằng chứng runtime sạch warning/error hoặc
đạt production readiness. Nếu tái diễn/gây job fail, lưu full driver log để điều
tra runtime/JVM riêng, không biến lỗi hạ tầng thành quarantine record.

Bộ test bao gồm boundary routing, within/across-batch dedup, idle/backlog, partial
sink failure, policy drift, conflicting IDs, correction retry, G0 và checkpoint
restart. Dữ liệu lỗi/late dùng filesystem fixture tạm, không tiêm vào Bronze thực.

G0 ở đây là fixture có seed cố định và ép từng anomaly để đảm bảo phủ nhánh. Nó
chứng minh routing trên các kịch bản đó, chưa phải benchmark hoặc báo cáo precision/
recall thống kê trên toàn bộ workload production. Freshness SLO chưa được đo.

## 14. Bài tập và evidence cho portfolio

1. Vẽ lại timeline cho hai batch có event time 10:05, 10:03, 10:10; chỉ rõ W nào
   được dùng trước và sau mỗi batch. Thử thay kích thước batch để thấy ảnh hưởng.
2. Tìm dòng code khiến một batch PREPARED không được bỏ qua để chạy batch mới.
3. Giải thích vì sao DLQ có thể có hai delivery còn history chỉ có một event.
4. Mô tả trình tự phục hồi nếu history commit thành công rồi mark-corrected lỗi.
5. Vì sao không dùng arrival order để quyết định current lifecycle? Đây là cầu nối
   sang mốc 3.3 với state rank, terminal lock và event-time timer.

Nên lưu: output pytest, batch journal PREPARED/COMPLETED trong fault-injection test,
đối chiếu tập event IDs trước/sau correction, cùng hình timeline W. Khi phỏng vấn,
hãy nói rõ native watermark và application-level routing khác nhau ở đâu, và vì
sao không thể gọi multi-table writes là một ACID transaction duy nhất.
