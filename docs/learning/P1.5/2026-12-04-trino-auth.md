# P1.5b — Xác thực, phạm vi dữ liệu và audit Trino

## 1. Mục tiêu, phạm vi và trạng thái

Đã nghiệm thu một lát cắt P1.5: hai principal đăng nhập thật qua HTTPS, nhìn thấy
hai tập dòng khác nhau và có audit đối chiếu query ID. Đây là fixture kiểm thử;
P1.5 và P1 vẫn PARTIAL. Catalog/Delta dùng dữ liệu đã có từ batch trước.
Xem [bằng chứng](../../evidence/P1.5/2026-12-04-trino-auth.md) và
[handoff](../../planning/state/sessions/2026-12-04-p1-5-trino-auth.md).

## 2. Nền tảng lý thuyết

Authentication chứng minh người gọi giữ credential; authorization quyết định họ
được làm gì. Header `X-Trino-User` tự khai chưa chứng minh danh tính. Batch này
dùng password authenticator trên HTTPS rồi kiểm tra quan hệ principal–user và
cấm impersonation. TLS bảo vệ credential trên đường truyền; client phải kiểm tra
chứng thư và hostname, không chỉ đổi URL sang HTTPS.

Row filter được engine áp dụng trước khi trả kết quả. Khi Ops thêm điều kiện
`WHERE id = 2`, filter `id = 1` vẫn tồn tại nên COUNT bằng 0. Quyền read-only và
SELECT bổ sung giới hạn hành động; một filter đơn thuần không thay thế quyền ghi.

Audit giúp nối yêu cầu với người gọi và kết quả. Query ID là khóa đối chiếu;
principal là người đã xác thực, còn user có thể là danh tính họ yêu cầu sử dụng.
Hai giá trị khác nhau trong lần giả danh bị chặn là bằng chứng cần giữ.

## 3. Luồng thực thi và kết quả

Fixture catalog đã dừng → kiểm tra image ID → khởi động PG/HMS/MinIO → tạo Trino
và collector riêng → tạo chứng thư/password/hash/rules → truy vấn HTTPS → Trino
áp policy → đọc Delta → gửi completed event → collector ghi JSONL và fsync → đối
chiếu bảy query ID → dừng dịch vụ, giữ volume.

Ops nhận `(1, 9223372036854775807)`; Finance nhận `(2, 0)`. Đây là hai dòng synthetic
với grain một bản ghi mỗi ID. Không chạy Spark writer, không tạo commit Delta mới.
INSERT, system catalog và giả danh bị từ chối; không có tự động thử lại truy vấn ghi.

## 4. Code/config thực tế

- [Runner](../../../scripts/accept_trino_auth.py): `Client` dùng
  `ssl.create_default_context(cafile=...)`; polling giữ nguyên endpoint HTTPS đã
  tin cậy. `policy()` tạo catalog read-only, SELECT theo table và filter theo user.
- [Compose](../../../docker/compose.trino-auth.yml): backend dùng network fixture
  đã có; collector ở mạng internal, không publish port; Trino chỉ publish loopback.
- [Collector](../../../scripts/trino_audit_sink.py): kiểm tra `X-Audit-Token`, giới
  hạn payload, `project_event()` chỉ giữ identity/query ID/state/error; không lưu
  SQL, kết quả, địa chỉ hay failure message. Ghi xong fsync mới phản hồi thành công.
- [Unit tests](../../../tests/unit/test_trino_audit.py): kiểm tra phép chiếu tối thiểu,
  giữ mã lỗi từ chối và loại principal sai kiểu/không xác thực.

Password file sử dụng format PBKDF2 mà source Trino 484 hỗ trợ: HMAC-SHA1,
600.000 iterations, salt ngẫu nhiên. Không được tự đổi sang SHA256 cùng format rồi
giả định server hiểu. Keytool từ chính image tạo PKCS12; không cần cài OpenSSL host.

## 5. Quan sát và quyết định engineering

Lần 01 helper chờ HTTP 403 khi Ops giả danh Finance, nhưng Trino trả lỗi SQL
`PERMISSION_DENIED`. Audit thực tế ghi user Finance, principal Ops, state FAILED.
Đây là sai assertion, không phải quyền đã lọt. Sửa helper để kiểm tra đúng lớp lỗi
và đối chiếu identity; lần 02 đạt toàn bộ 23 kiểm tra. Giữ cả hai báo cáo.
Rà soát cuối bổ sung observed/expected, hash source và guard không báo PASS nếu cleanup
lỗi. Lần 03 chạy lại đúng source bàn giao và đạt đủ 23 kiểm tra; không cộng các lần chạy.

Tách auth project khỏi administrative Trino giúp đường kiểm thử có ranh giới rõ.
Backend dùng lại metadata/Delta đã nghiệm thu, chỉ khởi động khi fixture đang dừng.
Không đổi credential của deployment chính và không reset checkpoint để tạo kết quả.

## 6. Trade-offs và alternatives

| Lựa chọn | Lợi ích | Hạn chế / khi cân nhắc khác |
| --- | --- | --- |
| File password + file policy | Nhỏ, kiểm chứng trực tiếp trên Trino 484 | Quản lý user thủ công; không chứng minh enterprise SSO |
| Chứng thư tự ký, trust rõ ở client | Không cần CA ngoài; vẫn kiểm tra TLS | Chỉ fixture localhost, chứng thư bảy ngày |
| HTTP event listener + collector nội bộ | Nối query ID với principal thực tế | Async; chưa fail-closed hoặc immutable khi collector lỗi |
| Hệ thống identity/audit tập trung | Phù hợp vòng đời người dùng và nhiều node | Ngoài lát cắt hiện tại, cần thêm vận hành và kiểm thử |

## 7. Kiểm thử và giới hạn

| Check | Thực tế | Ý nghĩa |
| --- | --- | --- |
| `accept_trino_auth.py ... --output .../p15-auth-03` | Exit 0, 23 checks PASS | Docker thật trên source cuối, bao gồm negative cases và health |
| `pytest tests/unit --fail-on-skip -q` | 110 PASS, 0 skip, 3,87 giây | 105 regression + 5 audit tests; không thay thế integration |
| Ruff check / format check | PASS; 39 file đúng format | Kiểm tra tĩnh |
| Lần 01 | Exit 1 sau 10 checks đạt | Bảo tồn thất bại, không cộng vào điểm lần 02 |

Hai user ở đây là probe, chưa phải định nghĩa quyền Ops/Finance cuối cùng. Chưa
kiểm chứng Superset chuyển danh tính viewer xuống Trino, audit mất mạng, toàn bộ
SQL đối kháng hay tài nguyên topology đầy đủ. Auth failure trước khi tạo query
không có completed-query event; không được gọi đó là audit đủ mọi request.
`.env` không thay đổi; chưa gọi Google API hoặc kích hoạt billing.

## 8. Câu hỏi phỏng vấn và trả lời mẫu

### Vì sao chỉ truyền username xuống Trino chưa đủ?

**Trả lời:** Username là dữ liệu người gọi có thể tự đặt. Em xác thực password qua
HTTPS, ràng buộc principal với user và chặn impersonation tại engine. Test Ops dùng
header Finance bị PERMISSION_DENIED; audit vẫn giữ principal Ops nên không đánh
đồng danh tính tự khai với người đã xác thực.

### Làm sao chứng minh row filter không chỉ nằm ở giao diện?

**Trả lời:** Em gọi SQL trực tiếp bằng hai credential. Cùng một bảng trả hai tập
dòng khác nhau; yêu cầu COUNT dòng của user kia trả 0. Hai user cũng không INSERT
hoặc đọc system runtime được. Kết quả chứng minh ranh giới engine cho suite này,
chưa chứng minh mọi bề mặt BI hay mọi kiểu tấn công SQL.

### Audit có đảm bảo không mất sự kiện không?

**Trả lời:** Chưa. Collector fsync trước ACK, nhưng listener bất đồng bộ và storage
chưa immutable. Batch bắt buộc tìm đủ bảy query ID, nên thiếu event làm nghiệm thu
thất bại; điều đó không có nghĩa truy vấn production tự fail khi audit hỏng. Cần
kiểm thử outage, retry, dedup và chính sách mất audit ở giai đoạn hardening.

### Vì sao vẫn giữ lần test thất bại?

**Trả lời:** Nó cho thấy giả định HTTP-status ban đầu sai và cách sửa dựa vào event
thật. Em giữ input, failure và kết quả lần sau, không sửa policy cho test dễ đạt
hay chỉ báo các case thành công. Reviewer có thể tái dựng quyết định từ query ID.

## 9. Keywords và tài liệu

- Authentication / authorization; principal / effective user; impersonation.
- Engine row filtering, read-only catalog, TLS trust, PBKDF2, completed query event.
- Async audit, fsync, query-ID correlation, negative testing, fail-closed.
- Context7 dùng `/trinodb/trino`; nội dung nhánh current/master, không có bộ tài liệu
  riêng 484 trong kết quả. Cấu hình đã được chạy thật trên image 484.
- [Password file](https://trino.io/docs/current/security/password-file.html),
  [TLS](https://trino.io/docs/current/security/tls.html),
  [file access control](https://trino.io/docs/current/security/file-system-access-control.html),
  [HTTP events](https://trino.io/docs/current/admin/event-listeners-http.html).
- Source đúng tag 484: [password hashing](https://github.com/trinodb/trino/blob/484/plugin/trino-password-authenticators/src/main/java/io/trino/plugin/password/file/EncryptionUtil.java)
  và [event serialization](https://github.com/trinodb/trino/blob/484/plugin/trino-http-event-listener/src/main/java/io/trino/plugin/httpquery/HttpEventListener.java).

## 10. Tự kiểm tra và bước tiếp theo

Tự giải thích tại sao audit của lần giả danh có principal Ops nhưng user Finance;
thử nêu hậu quả nếu chỉ lưu user. Khi tái chạy dùng thư mục mới, không xóa attempt cũ.

Bước kế tiếp là Spark Thrift + một dbt model chạy lại không sinh trùng. Sau đó
Superset delegation, Django auth, Google free model/tool/quota và freeze toàn stack.
Chưa chuyển P2 khi các gate P1.5 bắt buộc vẫn còn mở.
