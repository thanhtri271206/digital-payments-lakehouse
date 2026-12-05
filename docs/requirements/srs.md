# SOFTWARE REQUIREMENTS SPECIFICATION (v4.1 — Consistency Review Draft) — DE PORTFOLIO PROJECT 2

## Governed Digital Payments Lakehouse for BI and AI

> **Mục đích tài liệu:** Single Source of Truth (SSOT) cho yêu cầu dự án, tổng hợp baseline Q1–Q46 và 16 câu trả lời discovery. Phạm vi do người dùng chọn được ghi CONFIRMED; công nghệ, chính sách chi tiết và acceptance do người thiết kế đề xuất được ghi PROPOSED. Bản này sẵn sàng review, chưa tuyên bố feasibility gates hoặc implementation đã hoàn tất.
> **Trạng thái hiện tại:** Theo code và milestone records, dự án đã có Simulator, Bronze ingestion và Silver đến checkpoint 3.2; lifecycle/current-state, operational Gold và đối soát EOD còn phía trước. Chưa chạy lại các kiểm thử trong phiên rà soát này.
> **Ưu tiên hiện tại (user-confirmed):** Chốt yêu cầu, thiết kế và kế hoạch hoàn thiện trước khi tiếp tục triển khai tính năng. Không tiếp tục checkpoint 3.3 trong giai đoạn discovery này.
> **Thiết kế và kế hoạch:** [Architecture and Delivery Plan](../architecture/platform_design.md). Các milestone records cũ là evidence lịch sử, không thay thế roadmap mới ở mục 7. Mục 0 lưu quyết định discovery; mục 8–11 đặc tả phần mở rộng và tiêu chí review.
> **Schema và rà soát:** [Synthetic Data Catalog](../data/synthetic_data_catalog.md) đặc tả typed schemas, grain, keys và generation order; [System Consistency Review](../reviews/system_consistency_review.md) ghi mismatch, fixes và runtime gaps chưa sửa. Kết quả test cũ không thay fresh verification; pytest trong phiên này bị chặn bởi base interpreter của local venv không tồn tại.
> **Kế hoạch thực thi đã ghi:** [Roadmap và tiến độ](../planning/implementation_roadmap.md) là mục lục P0–P9, liên kết tới milestone chi tiết theo phase. [Stack và quy ước thực thi](../planning/stack_and_rules.md) ghi các công nghệ đã chọn, gồm Django 5.2 LTS cho ứng dụng agent/Steward. Việc ghi kế hoạch không đồng nghĩa đã chạy implementation hoặc compatibility gates.

## 0. QUẢN LÝ THAY ĐỔI SCOPE & DISCOVERY

### 0.1. Những thay đổi đã xác nhận

| ID | Thay đổi | Nguồn | Trạng thái |
| --- | --- | --- | --- |
| CHG-01 | Bỏ ràng buộc thời gian 2–3 tháng / khoảng 200 giờ; ưu tiên độ hoàn thiện portfolio. | Yêu cầu người dùng trong phiên mở rộng scope. | CONFIRMED |
| CHG-02 | Bổ sung semantic layer, dữ liệu phục vụ LLM và analytics agent; các lựa chọn cụ thể được chốt qua discovery. | Yêu cầu người dùng trong phiên mở rộng scope. | CONFIRMED SCOPE; DESIGN PROPOSED ở mục 9–11 |
| CHG-03 | Bổ sung bảo vệ PII, masking và phân quyền theo phòng ban/người dùng ở cấp catalog, bảng, cột, dòng. | Yêu cầu người dùng trong phiên mở rộng scope. | CONFIRMED SCOPE; DESIGN PROPOSED ở mục 8 |
| CHG-04 | Hoàn thành scope, thiết kế và kế hoạch trước khi tiếp tục implementation. | Yêu cầu người dùng trong phiên cập nhật SRS. | CONFIRMED |
| CHG-05 | Trọng tâm là nền tảng DE phục vụ BI và AI; agent là consumer thực tế, có implementation và evaluation. | Discovery vòng 1: lựa chọn 1A. | CONFIRMED |
| CHG-06 | Giữ tổng ngân sách dự án dưới 100.000 VND. Không có ngân sách định kỳ được duyệt. | Discovery vòng 1: lựa chọn 2A. | CONFIRMED |
| CHG-07 | Chỉ phục vụ portfolio DE; rubric SE373 không phải ràng buộc. | Discovery vòng 1: lựa chọn 3A. | CONFIRMED |
| CHG-08 | Agent chỉ đọc, dùng metric/tool chuẩn kết hợp sinh SQL có giới hạn trên serving objects được phép. | Discovery vòng 2: lựa chọn 4B. | CONFIRMED |
| CHG-09 | Phân quyền nội bộ theo phòng ban và danh mục merchant/partner được giao; không bổ sung merchant self-service vào scope hiện tại. | Discovery vòng 2: lựa chọn 5A. | CONFIRMED |
| CHG-10 | Phần cứng: GPU RTX 3060, RAM 32 GB, 100 GB đĩa cho dự án. Dung lượng VRAM chưa xác nhận. | Discovery vòng 2: câu trả lời 6. | CONFIRMED; VRAM OPEN |
| CHG-11 | Vai trò Privacy/Compliance Steward tra cứu PII gốc qua luồng riêng được audit; agent không nhận PII gốc. | Discovery vòng 3: lựa chọn 7B. | CONFIRMED |
| CHG-12 | Data for LLMs gồm metadata/semantic context và tài liệu nghiệp vụ/sự cố có truy hồi, quyền truy cập, version và provenance. | Discovery vòng 3: lựa chọn 8B. | CONFIRMED |
| CHG-13 | Local hoàn chỉnh là điều kiện nghiệm thu; cloud showcase tùy chọn sau này. Thiết kế hỗ trợ chuyển sang cloud với effort trung bình. | Discovery vòng 3: lựa chọn 9A và giải thích bổ sung. | CONFIRMED INTENT; PORTABILITY AC DRAFT |
| CHG-14 | Agent phải phục vụ cả Payment Operations và Finance/Reconciliation, với bộ câu hỏi giới hạn cho từng nhóm. | Discovery vòng 4: lựa chọn 10C. | CONFIRMED |
| CHG-15 | Governance gồm retention và yêu cầu xóa/ẩn danh PII; giữ dữ liệu tài chính theo chính sách và ngăn replay làm PII xuất hiện lại. | Discovery vòng 4: lựa chọn 11B. | CONFIRMED BEHAVIOR; POLICY DETAILS OPEN |
| CHG-16 | Agent nhớ ngữ cảnh trong một phiên, hỗ trợ câu hỏi tiếp nối; không yêu cầu memory qua nhiều phiên. | Discovery vòng 4: lựa chọn 12B. | CONFIRMED |
| CHG-17 | Kết quả đối soát mặc định hiện hành, cho phép truy vấn/chọn run hoặc version cũ để tái lập và so sánh. Không mở rộng thành arbitrary knowledge-as-of query. | Discovery vòng 5: lựa chọn 13B. | CONFIRMED; DEFAULT-RUN POLICY PROPOSED ở mục 9.3 |
| CHG-18 | Data/application stack local, inference qua API model bên ngoài; không yêu cầu local inference làm baseline. | Discovery vòng 5: lựa chọn 14B. | CONFIRMED; PROVIDER bổ sung ở CHG-20 |
| CHG-19 | Agent hỗ trợ và được đánh giá bằng cả tiếng Việt lẫn tiếng Anh. | Discovery vòng 5: lựa chọn 15C. | CONFIRMED |
| CHG-20 | Dùng Google API miễn phí hiện có cho inference. Tích hợp đề xuất là Gemini Developer API; model ID, account quota và SDK version được kiểm chứng tại feasibility gate. | Discovery câu 16A và thông tin Google API Free. | CONFIRMED PROVIDER INTENT; ACCOUNT CAPABILITY UNVERIFIED |

### 0.2. Cách đọc baseline trong thời gian cập nhật

- Các nhãn `LOCKED`/`CONFIRMED` trong nội dung v3.0 bên dưới mô tả quyết định baseline trước đây; không có nghĩa các quyết định đó đã được tái xác nhận cho scope mở rộng.
- Giữ baseline nghiệp vụ streaming và đối soát làm đầu vào rà soát. Chỉ thay đổi yêu cầu khi có lý do và ghi lại quyết định.
- Đánh giá tại [ai_governance_scope_assessment.md](../archive/discovery/ai_governance_scope_assessment.md) là đề xuất kiến trúc và phạm vi, không tự trở thành requirement đã duyệt.
- Không tự chọn công nghệ, giới hạn chi phí, mục tiêu agent hoặc ma trận quyền khi chưa giải quyết câu hỏi phụ thuộc.
- Câu hỏi discovery phải kèm recommendation, lý do và đánh đổi của từng phương án; ghi nhận lựa chọn riêng với khuyến nghị.

### 0.3. Decision register — cần chốt trước baseline mới

| ID | Quyết định cần chốt | Ảnh hưởng | Trạng thái |
| --- | --- | --- | --- |
| DEC-01 | Nền tảng DE phục vụ BI và AI là trọng tâm; agent là consumer thực tế. | Đầu tư chiều sâu vào correctness, governance, executable semantics và context cho LLM; agent phải chạy thật và được đánh giá. | CONFIRMED — vòng 1, 1A |
| DEC-02 | Tổng ngân sách dưới 100.000 VND; không có ngân sách định kỳ. | Local/free là ưu tiên; cần xác minh khả năng demo/evaluation và hạn mức trước khi phụ thuộc dịch vụ. Chi phí đã sử dụng chưa được thống kê. | CONFIRMED — vòng 1, 2A |
| DEC-03 | Chỉ portfolio DE; không cần đáp ứng rubric SE373. | Tài liệu môn học chỉ là tham khảo; không kế thừa bắt buộc framework, reviewer agent, số bảng hoặc số use case. | CONFIRMED — vòng 1, 3A |
| DEC-04 | Agent read-only, metric/tool + SQL giới hạn, phục vụ Operations và Finance, nhớ trong phiên. | Cần bộ câu hỏi hai nhóm, query budgets và session isolation; không mở rộng thành điều tra tự chủ hoặc memory dài hạn. | CONFIRMED SCOPE — 4B, 10C, 12B; AC DRAFT |
| DEC-05 | Quyền nội bộ theo phòng ban/phạm vi; Steward tra cứu PII riêng có audit; retention và xóa/ẩn danh chống tái xuất hiện qua replay. | Access matrix, identity và retention draft tại mục 8 và architecture plan. | CONFIRMED SCOPE; DESIGN PROPOSED |
| DEC-06 | Data/application stack local; inference qua API; cloud showcase tùy chọn, có yêu cầu portability. RTX 3060, RAM 32 GB, đĩa 100 GB. | Tiêu chí migration mục 0.6; architecture plan đề xuất serving/metadata và resource gate. | CONFIRMED SCOPE; DESIGN PROPOSED |
| DEC-07 | Kết quả tài chính hiện hành + truy vấn run/version cũ. | Default-run policy, metric catalog và manifest đề xuất ở mục 9; không mở rộng sang bitemporal reporting. | CONFIRMED SCOPE; SEMANTICS PROPOSED |
| DEC-08 | Evaluation, security acceptance, reliability và Definition of Done cho scope mới. | Bộ tiêu chí đề xuất ở mục 11 và roadmap mục 7. | PROPOSED FOR REVIEW |
| DEC-09 | Metadata/semantic context và tài liệu nghiệp vụ/sự cố có retrieval là data products cho LLM. | Cần pipeline tài liệu, policy-aware retrieval, version, provenance và đánh giá; không bắt buộc training dataset/fine-tuning. | CONFIRMED SCOPE — 8B; AC DRAFT |
| DEC-10 | Hỗ trợ tiếng Việt và tiếng Anh cho agent. | Cần aliases và evaluation theo từng ngôn ngữ, không chỉ điểm tổng. Tài liệu kỹ thuật vẫn theo quy ước tiếng Anh. | CONFIRMED — 15C |
| DEC-11 | Google API miễn phí hiện có; đề xuất Gemini Developer API với model ID cấu hình được. | Feasibility gate kiểm tra quyền API, free eligibility, quota, SDK/tool compatibility và estimate request/token budget; không tự nâng billing. | CONFIRMED PROVIDER INTENT — 16A; MODEL/QUOTA UNVERIFIED |

### 0.4. Đầu ra của đợt thiết kế lại

1. Chốt mục tiêu, phạm vi và các giới hạn tài nguyên; ghi rõ must-have, optional và out-of-scope.
2. Bổ sung requirements có ID, nguồn, mức ưu tiên, trạng thái và acceptance evidence; xử lý các mâu thuẫn với baseline.
3. Hoàn thiện data model, semantic definitions, access matrix và các luồng nghiệp vụ/agent.
4. Chọn kiến trúc triển khai bằng trade-offs và feasibility evidence; ghi rõ giả định chưa kiểm chứng.
5. Lập roadmap theo dependency/acceptance gate, đối chiếu với code đang có và phần cần điều chỉnh.
6. Chốt baseline mới trước khi tiếp tục implementation. Spike có chạy code/cloud phải được thống nhất phạm vi riêng trong giai đoạn thiết kế.

### 0.5. Yêu cầu mở rộng đã xác nhận ở mức hành vi

Các acceptance evidence bên dưới là cách kiểm chứng đề xuất cho hành vi đã chọn;
ngưỡng định lượng, bộ fixture và chi tiết policy sẽ được chốt ở các vòng tiếp theo.

| ID | Type | Statement | Priority | Source/Reason | Acceptance evidence | Status |
| --- | --- | --- | --- | --- | --- | --- |
| FR-AI-01 | Functional | Agent hỗ trợ metric/tool chuẩn và truy vấn SQL có giới hạn trên bảng/view phục vụ được duyệt. | MUST | 4B; phục vụ câu hỏi chuẩn và phân tích linh hoạt. | Demo cả hai đường truy vấn; SQL truy cập object ngoài allowlist bị từ chối. | CONFIRMED BEHAVIOR; AC DRAFT |
| FR-AI-02 | Functional | Agent phục vụ Payment Operations và Finance/Reconciliation với bộ câu hỏi giới hạn cho mỗi nhóm. | MUST | 10C; thể hiện freshness vận hành và correctness tài chính. | Evaluation riêng cho từng nhóm; không dùng điểm tổng để che chất lượng thấp của một nhóm. | CONFIRMED BEHAVIOR; AC DRAFT |
| FR-AI-03 | Functional | Nhớ metric/filter/time range đã xác nhận trong một phiên và hỗ trợ câu hỏi tiếp nối; hỏi lại khi ngữ cảnh mơ hồ. | MUST | 12B; tương tác phân tích trong phiên. | Kiểm thử thay đổi bộ lọc, mốc thời gian, câu hỏi mơ hồ và kết thúc phiên; không suy ra memory qua phiên mới. | CONFIRMED BEHAVIOR; AC DRAFT |
| FR-AI-04 | Functional | Hỗ trợ câu hỏi và trả lời tiếng Việt/Anh trên cùng định nghĩa metric và policy. | MUST | 15C; người dùng nội bộ và portfolio quốc tế. | Bộ câu hỏi hai ngôn ngữ kiểm tra cùng metric/filter; báo cáo accuracy riêng từng ngôn ngữ và persona. | CONFIRMED BEHAVIOR; AC DRAFT |
| FR-REC-11 | Functional | Truy vấn kết quả đối soát hiện hành hoặc chọn run/version lịch sử, kèm provenance của phiên bản đã dùng. | MUST | 13B; tái lập/so sánh v1 và v2. | Correction tạo v2, v1 vẫn truy vấn được bằng định danh; câu trả lời nêu run/version, completeness và data/semantic version. | CONFIRMED BEHAVIOR; AC DRAFT |
| SEC-AI-01 | Security | Agent chỉ đọc và không được vượt quyền của người dùng yêu cầu truy vấn. | MUST | Giới hạn chung của các phương án câu 4. | Từ chối DDL/DML, đọc dữ liệu ngoài scope và giả mạo danh tính; thực thi kiểm soát dưới tầng agent. | CONFIRMED BEHAVIOR; AC DRAFT |
| SEC-AI-02 | Security | Cách ly context, tool results và cache giữa các principal; context không cấp quyền truy cập. | MUST | 5A, 12B; ngăn câu hỏi tiếp nối dùng dữ liệu của người khác. | Hai phiên khác principal không chia sẻ dữ liệu; sau thu hồi quyền, follow-up/cache không được trả dữ liệu đã mất quyền. Chi tiết TTL/persistence còn thiết kế. | DERIVED REQUIREMENT; AC DRAFT |
| FR-GOV-01 | Functional / security | Quyền theo phòng ban kết hợp phạm vi merchant/partner được giao cho từng principal. | MUST | 5A; phân tách quyền chức năng và quyền trên dòng dữ liệu. | Hai người cùng phòng ban nhưng khác scope nhận tập dòng khác nhau; trường hợp không được cấp scope bị từ chối. | CONFIRMED BEHAVIOR; AC DRAFT |
| SCOPE-GOV-01 | Scope | Không xây merchant portal hoặc cơ chế đăng nhập cho merchant bên ngoài ở baseline mở rộng này. | OUT OF SCOPE | 5A; tập trung vào nhu cầu nội bộ. | Personas, UI và policy tests bám các vai trò nội bộ. | CONFIRMED |
| SEC-PII-01 | Security | Chỉ Privacy/Compliance Steward được tra cứu PII gốc trong luồng nghiệp vụ riêng được audit; agent không nhận PII gốc. | MUST | 7B; quyền đặc biệt có mục đích và tách khỏi phân tích thường ngày. | Principal được phép tra cứu qua luồng riêng; người khác bị từ chối. Đăng nhập Steward không làm agent được đọc PII gốc. Audit không sao chép PII không cần thiết. | CONFIRMED BEHAVIOR; AC DRAFT |
| FR-PII-02 | Functional / governance | Thực thi retention theo loại dữ liệu và xử lý yêu cầu xóa/ẩn danh danh tính; giữ dữ liệu tài chính theo chính sách riêng. | MUST | 11B; vòng đời PII ngoài masking. | Test request từ lúc nhận đến khi xác nhận hoàn tất; inventory raw/quarantine/DLQ/history/index/cache/log/export được xử lý hoặc có policy giải thích rõ. Không coi masking là xóa. | CONFIRMED BEHAVIOR; AC DRAFT |
| SEC-PII-03 | Security / reliability | Backfill, replay và tái lập index không làm PII đã xóa/ẩn danh được publish trở lại. | MUST | 11B; bảo vệ vòng đời danh tính khi xử lý lại dữ liệu. | Seed PII canary, xóa/ẩn danh, replay dữ liệu cũ rồi rebuild context; canary không xuất hiện ở serving/retrieval. State dùng để ngăn tái xuất hiện được bảo vệ và có retention riêng. | CONFIRMED BEHAVIOR; AC DRAFT |
| FR-CTX-01 | Functional | Publish metadata, semantic context và tài liệu nghiệp vụ/sự cố phục vụ truy hồi theo quyền. | MUST | 8B; giải thích dữ liệu bằng context có nguồn. | Context có source ID/version, quyền, trạng thái cập nhật và trích dẫn; refresh/xóa tài liệu được phản ánh ở retrieval. | CONFIRMED BEHAVIOR; AC DRAFT |
| SCOPE-AI-02 | Scope | Không bắt buộc sản phẩm training dataset hoặc fine-tuning model trong scope hiện tại. | OUT OF SCOPE | 8B; tập trung dữ liệu/context phục vụ inference. | Evaluation data tách khỏi context mà agent truy cập. | CONFIRMED |
| NFR-DEP-01 | Deployment | Data/application stack (pipeline, storage, governance, semantic serving, retrieval và agent application) chạy local; inference gọi model API bên ngoài. Cloud data-platform showcase không phải điều kiện hoàn thành. | MUST | 9A + 14B; local không đồng nghĩa offline inference. | E2E local với model API thật, ghi rõ network/key/quota requirements; kiểm thử deterministic dùng stub nhưng không thay evidence chất lượng model. | CONFIRMED BEHAVIOR; AC DRAFT |
| NFR-AI-01 | Reliability / cost | API timeout, rate limit hoặc hết quota không làm dừng ingestion/đối soát và không tạo câu trả lời số liệu giả. | MUST | Derived từ 14B và ngân sách. | Retry có giới hạn, timeout, trạng thái unavailable rõ ràng; ghi model/version, tokens và cost/quota trong benchmark. | DERIVED REQUIREMENT; AC DRAFT |
| SEC-EGRESS-01 | Security | Payload gửi API chỉ gồm context và kết quả được phép, không chứa PII gốc hoặc secrets. | MUST | 7B + 14B; mở rộng ranh giới ra ngoài máy local. | Test canary trên prompts/tool results/error messages gửi model; nội dung người dùng nhập cũng qua kiểm soát trước khi gửi. Provider logging/retention được đánh giá khi chọn API. | DERIVED REQUIREMENT; AC DRAFT |
| NFR-PORT-01 | Maintainability | Thiết kế hỗ trợ chuyển sang cloud với effort trung bình. | MUST | Yêu cầu bổ sung câu 9; tránh phải viết lại nghiệp vụ. | Tiêu chí đề xuất ở mục 0.6; chưa tuyên bố migration đã chạy hoặc được benchmark. | CONFIRMED INTENT; AC DRAFT |

Danh sách bảng/metric cho phép, chi tiết policy PII, semantics của các chỉ số và
cơ chế xác thực chưa được suy ra đầy đủ từ các lựa chọn này. Không dùng một tài khoản
đặc quyền chung để coi như đã kiểm chứng cách ly quyền giữa người dùng.

### 0.6. Portability — đề xuất tiêu chí cho “effort trung bình”

Đây là acceptance draft cần chốt cùng kiến trúc, không phải cam kết số ngày migration.

- Business logic cho lifecycle, đối soát và metric không chứa endpoint, bucket/path,
  credential hoặc danh tính đặc thù môi trường. Các giá trị này được cấu hình theo deployment.
- Chuyển môi trường được phép thay deployment/IaC, secrets, network, storage/catalog
  bindings, identity/group mapping và adapter/dialect đã chỉ rõ. Không viết lại thuật toán
  đối soát, định nghĩa metric hay quyết định nghiệp vụ của agent.
- Chọn rõ một đích cloud tham chiếu trong migration runbook; không cam kết tương thích
  mọi cloud hoặc mọi dịch vụ managed. Đề xuất đích tham chiếu là AWS object storage +
  managed Spark/SQL trong architecture plan; chưa được triển khai/kiểm chứng.
- Có inventory các việc phải làm: chuyển dữ liệu, đăng ký table/catalog, ánh xạ policy,
  khởi tạo checkpoint/replay an toàn, chuyển secrets, kiểm tra context index và audit.
- Có cùng bộ fixture/acceptance cho outputs nghiệp vụ và allow/deny policies để kiểm tra
  trên đích mới; không đòi syntax policy hoặc cấu hình compute giống local.
- Nghiệm thu local gồm kiểm tra code/config và migration runbook. Khi chưa chạy trên cloud,
  ghi rõ portability là thiết kế có kiểm chứng ở local, chưa phải migration được chứng minh.
- Không bổ sung hàng loạt abstraction hoặc triển khai hai stack chỉ để dự phòng migration.

---

## 1. BỐI CẢNH, MỤC TIÊU & NGUYÊN TẮC LÀM VIỆC

### 1.1. Hồ sơ & Mục tiêu (CONFIRMED)

- **Bối cảnh:** Sinh viên năm 3 ngành Hệ thống Thông tin (UIT-VNUHCM).
- **Định hướng:** Data Engineer / Big Data (mục tiêu Intern/Fresher nâng lên Junior, ứng tuyển đầu năm 2027 tại các doanh nghiệp lớn/ngân hàng ở Việt Nam như FPT, Viettel, VNPT, KMS, Bosch...).
- **Kinh nghiệm nền tảng:** Đã hoàn thành Project 1 (`crypto-coin-pipeline`) với Airflow 3, Async HTTPX, MinIO/S3, DuckDB/MotherDuck, dbt (Kimball Star Schema, 145 tests, data contracts), Pydantic v2, Docker, GitHub Actions CI, Streamlit.
- **Mục tiêu Project 2:** Phải khác biệt hoàn toàn với Project 1, tập trung giải quyết các khoảng trống: **Streaming, Stateful Processing, Event-time & Watermarking, Multi-source Ingestion, 3-Way Financial Reconciliation, Distributed Compute (Spark/Databricks), Delta Lake ACID, Failure Recovery & Idempotency**.
- **Mục tiêu mở rộng (CONFIRMED):** Nền tảng DE phục vụ BI và AI với semantic layer, context nghiệp vụ có retrieval, governance thực thi và analytics agent read-only cho Operations/Finance. Governance bao gồm quyền theo phòng ban/phạm vi, PII lookup riêng cho Steward, retention và xóa/ẩn danh chống tái xuất hiện qua replay. Agent hỗ trợ metric tools, SQL giới hạn và hội thoại trong phiên.
- **Ngôn ngữ tài liệu kỹ thuật:** README, ADR và tài liệu kiến trúc viết bằng **Tiếng Anh (English)**.

### 1.2. Ràng buộc Dự án (Constraints — UNDER REVISION)

- **Thời gian:** Không còn áp dụng giới hạn cũ 2–3 tháng / khoảng 200 giờ. Ưu tiên hoàn thiện theo acceptance gates; chưa đặt deadline mới.
- **Ngân sách (CONFIRMED — discovery vòng 1):** Giữ tổng chi phí dự án dưới 100.000 VND; ưu tiên Local Docker và dịch vụ miễn phí. Chưa có ngân sách định kỳ. Cần thống kê chi phí đã dùng và dự trù demo/evaluation trong trần này; không coi free tier/quota là bảo đảm dịch vụ lâu dài.
- **Phần cứng Local:** GPU RTX 3060, RAM 32 GB, 100 GB đĩa cho dự án (xác nhận discovery vòng 2). VRAM chưa xác nhận. CPU Intel Xeon W2133 3.6 GHz và khả năng chạy Docker là thông tin baseline trước đó, chưa xác nhận lại. Chưa benchmark model hoặc mức tiêu thụ tài nguyên toàn stack.
- **Inference (CONFIRMED — 14B):** Agent application chạy local và gọi Google model API bên ngoài. Demo cần mạng, API credentials và quota; không yêu cầu model offline/local. Model ID và quota thực có chưa kiểm chứng. Không cần mua GPU hay chốt VRAM để hoàn thành baseline này.
- **API provider (CONFIRMED — 16A):** Google API Free hiện có; đề xuất tích hợp Gemini Developer API. Không cố định model chưa kiểm chứng hoặc quota từ tài liệu chung. Ghi model ID, SDK lock, active project limits và timestamp trong evidence; không đưa key vào repo, chat, browser code hoặc log. Không tự động chuyển sang model/service có tính phí.
- **Cloud (CONFIRMED — discovery vòng 3):** Local hoàn chỉnh là bắt buộc; cloud showcase là tùy chọn sau này. Giữ yêu cầu portability ở NFR-PORT-01; AWS/Databricks là ứng viên tham chiếu từ baseline, chưa phải đích migration mới đã chốt. Không phụ thuộc account/quota cloud để hoàn thành core demo.

### 1.3. Working Agreement (Cách làm việc giữa Mentor & Học viên)

1. **Không nhảy cóc:** Đi từ Requirement -> Data Behavior -> Failure Mode -> Engineering Solution -> Technology.
2. **Cách thức triển khai (mentor workflow hiện hành):**
   - Agent bắt đầu session bằng đối chiếu state, roadmap, code/config và evidence; chọn milestone đủ dependency. Không bắt đầu lại discovery hoặc nhảy tới checkpoint cũ.
   - Với yêu cầu continuation, agent triển khai một medium milestone hoặc 2–4 việc nhỏ liên quan, test/review rồi cập nhật tiến độ theo DoD. Objective lớn hơn được chia nhiều batch và tiếp tục, không tạo approval gate cho từng checkpoint.
   - Sau mỗi batch, trình bày nội dung đã làm và learning notes tiếng Việt: lý thuyết, thực thi/code, vấn đề và quyết định engineering, trade-offs/alternatives, tests/limits, câu hỏi phỏng vấn kèm trả lời và keywords. Không yêu cầu học viên tự code hoặc tự trả lời trước trừ khi họ yêu cầu chế độ luyện tập.
   - Follow [mentor workflow](../../.agents/workflows/start-session.md); user request hiện tại và quyền thực thi vẫn quyết định phạm vi. Review/docs-only không tự bắt đầu implementation.
3. **Phương pháp cắt lát:** Áp dụng **Vertical Slicing (Agile Tracer Bullet)** — xây dựng luồng E2E đơn giản chạy thông suốt trước, sau đó đắp dần các lớp phức tạp (Watermark, SCD2, DLQ, Circuit Breaker).

---

## 2. DOMAIN, PERSONAS & BUSINESS CAPABILITIES

### 2.1. Domain đã chốt

**Digital Payments / E-Wallet — Transaction Monitoring & 3-Way Reconciliation Platform**

- Hệ thống ví điện tử giả lập xử lý giao dịch qua nhiều kênh/đối tác thanh toán (Payment Channels/Gateways), ghi nhận sổ cái nội bộ (Internal Wallet Ledger) và đối soát cuối ngày (EOD T+1) với tệp thanh toán từ đối tác (Partner Clearing CSV) cùng sao kê ngân hàng (Bank Statement).
- **Nguyên tắc kiến trúc cốt lõi:** Loại bỏ hoàn toàn tư duy _"Batch là backup cho Streaming"_. Luồng Near-Real-Time (Streaming) và luồng EOD (Batch) tồn tại độc lập vì phục vụ hai mục đích nghiệp vụ khác nhau.

### 2.2. Nhóm Người dùng (Personas) & Nhu cầu

1. **Payment Operations:** Giám sát giao dịch gần thời gian thực (freshness ~30s), theo dõi tỷ lệ thành công (success rate), độ trễ, lý do lỗi, phát hiện giao dịch bị kẹt (`STUCK`) và sự suy giảm hiệu năng của đối tác (partner degradation).
2. **Finance / Reconciliation Operations:** Đối soát EOD/T+1 giữa 3 nguồn (Ledger - Partner - Bank), phân loại sai lệch (missing, orphan, amount mismatch, duplicate, timing mismatch) và drill-down về từng giao dịch gốc.
3. **Data / BI Analyst:** Phân tích lịch sử trên Data Warehouse/Marts (GMV, funnel chuyển đổi, hiệu quả theo merchant/ngành hàng).
4. **Risk / Compliance:** Chỉ phát hiện các tín hiệu rủi ro dựa trên tập luật tĩnh (rule-based velocity/threshold), **không** làm ML Fraud hay tự động khóa tài khoản.
5. **Data Platform Engineering:** Giám sát độ trễ pipeline, lag, tỷ lệ lỗi/quarantine, đảm bảo chạy lại lũy đẳng (idempotent rerun) và backfill có kiểm soát.
6. **Privacy / Compliance Steward (scope mở rộng, 7B):** Tra cứu PII giả lập gốc qua luồng riêng được audit. Không truyền quyền PII gốc sang analytics agent; chi tiết mục đích tra cứu và access matrix sẽ được đặc tả riêng.

---

## 3. SOURCE INVENTORY, DATA SCHEMAS & REALISM SPEC

### 3.1. Quy chuẩn Toàn cục (Global Data Standards)

- **Biểu diễn tiền tệ (`amount_minor`):** Bắt buộc dùng số nguyên (`BIGINT` / integer minor unit, ví dụ `100000` VND). Tuyệt đối không dùng `FLOAT`/`DOUBLE` để tránh sai số dấu phẩy động.
- **Mô hình thời gian (Timestamp Model):** Tách biệt rõ `event_time` (thời điểm sự kiện nghiệp vụ xảy ra) và `ingestion_time` (thời điểm nền tảng nhận sự kiện). Mọi chỉ số nghiệp vụ phải tính theo `event_time`.
- **Quy chuẩn Múi giờ (Timezone):** Lưu trữ nội bộ chuẩn hóa theo `UTC`. Tầng hiển thị báo cáo/dashboard và mốc chốt sổ cuối ngày (cutoff) quy chiếu theo `Asia/Ho_Chi_Minh (UTC+07:00)`. Chủ động giả lập nguồn lệch múi giờ (`UTC` vs `UTC+07`) để kiểm thử lỗi biên ngày (cutoff boundary).
- **Quy mô dữ liệu (Scale Parameters):**
  - Normal workload: `100K–500K transactions/day` (~100K users, ~5K merchants).
  - Stress / Benchmark: `1M`, `5M`, `10M transactions/day`.
  - Lưu trữ: Raw retention `30–90 ngày`, Historical analytical data `6–12 tháng`.

### 3.2. Chi tiết các Nguồn Dữ liệu (S1–S5 & Ground Truth G0)

> **Ràng buộc mở rộng (11B):** “Append-only/immutable” của dữ liệu tài chính không được hiểu là giữ mọi PII gốc vô thời hạn. Bản ghi tiền tệ và danh tính có lifecycle riêng. Thiết kế tiếp theo phải tách PII khỏi analytical keys và định nghĩa cách xử lý raw payload, historical files, replay và retention. Chưa tuyên bố schema hiện tại đã đáp ứng việc xóa PII.

#### S1 — Payment Gateway Event Stream (Kafka JSON, At-least-once)

- **Grain:** 1 event cho mỗi lần chuyển trạng thái giao dịch.
- **Schema:** `event_id`, `transaction_id`, `event_type`, `event_time`, `ingestion_time`, `user_id`, `merchant_id`, `payment_channel` (`BANK_A`, `GATEWAY_A`...), `payment_method` (`BANK_TRANSFER`, `CARD`, `WALLET_BALANCE`, `QR`), `amount_minor`, `currency`, `status_reason`, `producer_version`. (Không nhúng thuộc tính khả biến của Merchant/User vào event).
- **Vòng đời (Lifecycle):**
  `INITIATED (Rank 1)` -> `PAYMENT_METHOD_SELECTED (Rank 2)` -> `AUTHORIZED (Rank 3)` -> `PROCESSING (Rank 4)` -> Terminal States (`Rank 5`: `COMPLETED`, `FAILED`, `CANCELLED`, `EXPIRED`). Từ `COMPLETED` có thể chuyển sang `REFUNDED (Rank 6)`.

#### S2 — Wallet / Internal Ledger OLTP Simulator (Append-only + CDC)

- **Grain:** 1 dòng cho mỗi bút toán kế toán (ledger entry).
- **Schema:** `ledger_entry_id`, `transaction_id`, `account_id`, `entry_type` (`INSERT`, `ADJUSTMENT`, `REVERSAL`), `direction` (`DEBIT`/`CREDIT`), `amount_minor`, `currency`, `entry_time`, `business_date`, `reference_id`, `created_at`.
- **Schema mở rộng đề xuất:** Thêm `journal_id`, `financial_movement_id`, `payment_event_id`, `merchant_id`, `partner_id`, `movement_type` và `reconciliation_anchor`; typed contract tại S07 trong Synthetic Data Catalog. Mỗi journal cân DEBIT=CREDIT theo currency; chỉ một principal anchor/capture-refund để không cộng đôi tiền.
- **Invariants:** Không bao giờ `UPDATE` hoặc `DELETE` vật lý trên sổ cái. Điều chỉnh số liệu phải thông qua bản ghi `REVERSAL` hoặc `ADJUSTMENT` tham chiếu về giao dịch gốc.
- **CDC boundary:** `entry_type` là loại bút toán, không phải CDC operation. Ledger reversal vẫn là INSERT mới với envelope `op=c`. Core có thể mô phỏng envelope có position/commit time; chỉ claim real log-based connector sau khi triển khai và có evidence. Xem S07.

#### S3 — Master Data (`Merchant` SCD Type 2 & `User` Current-State)

- **Merchant Schema (SCD Type 2):** `merchant_id`, `merchant_name` (hỗ trợ tiếng Việt NFC/NFD), `category`, `city`, `status`, `effective_from`, `effective_to`, `is_current`. Hỗ trợ point-in-time join và late-arriving dimension.
- **User Schema (SCD Type 1):** `user_id`, `country`, `kyc_level`, `created_at`, `status`.
- **PII/key extension:** `user_id` hiện tại là stable analytical key; `user_key` ở serving là alias của cùng giá trị. Không sinh hai khóa ngẫu nhiên rồi coi như join được. Thêm restricted `user_private` chứa source subject mapping và PII giả lập; không thêm contact PII vào payment stream. S01–S05 trong catalog bổ sung partners, source-version metadata và wallet accounts.

#### S4 — External Partner Settlement Files & Bank Statements (Batch CSV)

- **Partner A (Gateway Settlement CSV - nhiều file trong ngày + file chốt EOD):** `transaction_id`, `settlement_id`, `settlement_time`, `amount`, `fee`, `net_amount`, `status`.
- **Partner B (Bank Statement CSV - hàng ngày):** `bank_reference`, `transaction_reference`, `value_date`, `amount`, `direction`, `fee`.
- **Proposed complete source contract:** S08–S10 trong Synthetic Data Catalog bổ sung partner/currency, capture-refund movement, settlement references và file/version/row metadata. Raw CSV amounts là exact decimal strings, normalize sang minor-unit BIGINT; bank cash so với partner net, không so trực tiếp với ledger gross. Bank rows ở transaction/movement grain; aggregated payouts chưa trong scope.

#### S5 — FX Source

- **Quyết định:** Loại bỏ Real FX API khỏi core scope. Chỉ dùng tỷ giá giả lập cố định/tham chiếu nếu cần.

#### S6 — Business Context Documents & Generation Metadata (scope 8B)

- `context_document_versions`: runbooks, rules và incidents giả lập có version, language, access labels, effective/available time và hash (S11 trong catalog).
- `generation_run`: seed, fixed base_time, generator/config/scenario/schema versions, artifact inventory và digest. Seed đơn lẻ không đủ full reproducibility khi code còn dùng wall clock.
- Đây là source artifacts/metadata, không yêu cầu thêm database service cho từng logical table. S1–S6 ở đây là source families; S01–S11 trong catalog là dataset IDs chi tiết, không phải cùng một dãy đánh số.

#### G0 — Simulator Ground Truth (Vũ khí kiểm chứng độ chính xác)

- Simulator sử dụng `deterministic seed` (ví dụ `seed = 20260930`). Khi sinh dữ liệu và chủ động tiêm lỗi (duplicate, late, stuck, poison, mismatch), Simulator ghi đồng thời bản chất thật của giao dịch vào `G0`.
- Dùng để đo lường tự động **Precision / Recall** của tầng Data Quality và thuật toán Đối soát (Reconciliation).
- Mở rộng thành `truth_transactions` (G0 hiện có), `truth_reconciliation`, `truth_scenarios`; expected results/causes chỉ evaluation runner đọc. Không index/expose gold data cho agent. Typed schemas trong Synthetic Data Catalog.

---

## 4. YÊU CẦU CHỨC NĂNG & PHI CHỨC NĂNG — BASELINE Q1–Q46

Các thay đổi có nguồn discovery được ghi ngay tại requirement liên quan. Những làm rõ
semantics/measurement ở mục 8–11 là đề xuất review cho baseline mới; không coi số cũ
là bằng chứng đã đo hoặc bỏ qua các xung đột đã được nêu.

### Nhóm 1: Near-Real-Time Monitoring & Streaming Reliability (Q1–Q9)

- **NFR-RT-01 (Freshness SLO - Q1, Q9):** End-to-end freshness (`serving_time - event_time`) đạt **p95 <= 30s, p99 <= 60s**. Theo dõi tách biệt với Event lateness (`ingestion_time - event_time`).
- **NFR-RT-02 (Throughput - Q2):** Baseline thiết kế `~5 events/s`, burst `~50 events/s` (cấu hình mở rộng lên kịch bản stress test).
- **NFR-RT-03 (Late/OOO & Correction - Q3, Q4, Q5, Q37; implementation-aligned):** Checkpoint 3.2 dùng application-level Delta journal, không phải native bounded Spark dedup state. Gate 1: `ingestion_time - event_time > 120s` -> DLQ (`SOURCE_LATENESS`), kể cả batch đầu. Gate 2: event_time nhỏ hơn watermark của previous completed batch -> DLQ (`BEHIND_WATERMARK`). Watermark = previous maximum eligible event_time -120s, không tiến theo wall clock/idle time; equality được nhận. Freeze policy/watermark trên retry. Native-state/scale evidence còn mở. Correction hiện mới sửa history và ack DLQ; current-state/Gold correction phải hoàn thiện ở gate tương ứng.
- **NFR-RT-04 & 05 (Crash & Outage Recovery - Q6, Q7):** Đảm bảo **At-least-once delivery + Idempotent downstream handling**. Khi streaming job sập (ngắn hạn 2 phút hoặc dài hạn 15 phút), khi bật lại phải xử lý toàn bộ backlog không mất dữ liệu, không nhân đôi kết quả tài chính; cho phép tạm thời vi phạm Freshness SLO trong lúc bắt kịp (catch-up) backlog.
- **NFR-RT-06 (Freshness vs. Correctness Priority - Q8):** Các chỉ số vận hành (Operational metrics) ưu tiên **Freshness**; các chỉ số tài chính/đối soát (Financial metrics) bắt buộc ưu tiên **Correctness**.

### Nhóm 2: Payment Lifecycle & Stuck Transaction Detection (Q10–Q14, Q45)

- **FR-LC-01 (Derived Stuck Status - Q10):** Nếu giao dịch nằm ở `PROCESSING` quá **5 phút** mà không có tiến triển hợp lệ -> gắn cờ trạng thái vận hành `operational_status = STUCK`, **giữ nguyên** trạng thái nghiệp vụ gốc `lifecycle_state = PROCESSING`.
- **FR-LC-02, 03, 04 (Dynamic Timer & Unsticking - Q11, Q12):** Sử dụng cơ chế **Dynamic Timer** tính từ thời điểm có sự kiện nghiệp vụ tiến triển hợp lệ gần nhất (`deadline = last_progress_event_time + 5 phút`). Không dùng heartbeat cấp transaction ở phiên bản đầu. Sự kiện hợp lệ mới đến sẽ gỡ cờ `STUCK`.
- **FR-LC-05 (Late Terminal Audit - Q13):** Khi nhận sự kiện kết thúc (`COMPLETED`...) đến muộn cho một giao dịch đang `STUCK`, sau khi validate hợp lệ sẽ cập nhật `lifecycle_state = COMPLETED`, gỡ trạng thái `STUCK` hiện tại nhưng bắt buộc giữ cờ lịch sử `was_ever_stuck = TRUE` để phục vụ phân tích vận hành.
- **FR-LC-06, 07 (Transition Matrix & Terminal Conflicts - Q14, Q45):** Áp dụng **Monotonic State Rank (1 -> 6) + Terminal Lock**.
  - Sự kiện bậc thấp đến muộn hơn sự kiện bậc cao vẫn được lưu vào bảng History nhưng không làm lùi trạng thái hiện tại và không reset timer.
  - Nếu xuất hiện 2 sự kiện Terminal mâu thuẫn nhau (ví dụ đã `COMPLETED` lại nhận thêm `FAILED`), tuyệt đối không tự động ghi đè; giữ nguyên trạng thái hiện tại và đẩy bản ghi xung đột vào `silver_lifecycle_exceptions`.

### Nhóm 3: Payment Channel & Partner Degradation (Q15–Q17, Q46)

- **FR-OPS-01, 02 (Detection Logic - Q15):** Phát hiện suy giảm hiệu năng đối tác dựa trên kết hợp 3 yếu tố: **Ngưỡng cố định** (`Success Rate < 90%`) HOẶC **Mức sụt giảm so với baseline** (`>= 8%`), kèm điều kiện **Số lượng giao dịch tối thiểu** (`>= 20 txns / 1 phút`, `>= 100 txns / 5 phút`). Chỉ cảnh báo trên Dashboard, không tự động đổi luồng định tuyến (routing).
- **FR-OPS-03 (Multi-window - Q16):** Sử dụng song song cửa sổ ngắn (`1 phút` - phát hiện sớm) và cửa sổ dài (`5 phút` - xác nhận suy giảm kéo dài).
- **FR-OPS-04 & SCOPE-OPS-01 (Hysteresis Recovery - Q17, Q46):** Chống hiện tượng nhấp nháy cảnh báo (_alert flapping_) bằng ngưỡng phục hồi riêng: chỉ đóng cảnh báo khi `Success Rate >= 95%` duy trì liên tục trong **2 cửa sổ liên tiếp**. Giữ cơ chế cảnh báo đơn giản qua bảng/biểu đồ, không xây dựng alerting engine phức tạp.

### Nhóm 4: Batch/EOD & 3-Way Reconciliation (Q18–Q22, Q38, Q39, Q46)

- **FR-REC-01..04 (Cutoff & Completeness Gate - Q18, Q46):** Chốt sổ theo `business_date` lúc `23:59:59 UTC+07:00`. Khởi chạy đối soát lần đầu lúc `01:00 AM (T+1)`. Kiểm tra sự hiện diện của đủ 3 nguồn (Ledger, Partner CSV, Bank CSV); nếu thiếu nguồn, bắt buộc gắn trạng thái run là `INCOMPLETE` (không được báo cáo là đối soát thành công).
- **FR-REC-05..09 (Version-aware File Ingestion - Q19, Q20, Q39):** Phân biệt file trùng lặp (duplicate) và file gửi đè sửa lỗi (corrected/resend) thông qua version/manifest metadata. Lưu trữ Append-only toàn bộ các phiên bản file kèm cờ `file_version` / `is_active` để chỉ đưa phiên bản hợp lệ mới nhất vào phiên đối soát. Nếu metadata mập mờ không phân xử được -> đẩy vào exception handling.
- **FR-REC-10 (Grace Period SLA - Q21, Q46):** Cho phép khoảng thời gian chờ (Grace Period) đến `06:00 AM (T+1)` để tự động chạy lại đối soát khi file trễ cập bến. Quá `06:00 AM` vẫn `INCOMPLETE` mới phát cảnh báo `CRITICAL_SLA_BREACH`.
- **FR-PLAT-01 (Versioned Backfill/Replay - Q22, updated by 13B):** Khi chạy lại đối soát hoặc backfill (ví dụ sửa logic cho ngày `T-5`), không xóa kết quả cũ mà sinh `run_version` mới (`v1`, `v2`...). Serving hỗ trợ kết quả hiện hành và chọn run/version cũ. Chính sách chọn bản hiện hành phải phân biệt latest attempted và latest certified; đây là chi tiết thiết kế còn mở, không được âm thầm coi một run `INCOMPLETE` là kết quả tài chính hoàn tất.
- **Matching Hierarchy & Break Types:**
  - Level 1: Khớp chính xác theo khóa tham chiếu (`transaction_id` / `settlement_id` / `bank_reference`) trong cùng partner, currency và financial movement/capture-refund context. Không join chỉ transaction_id rồi trộn capture với refund.
  - Level 2: Khớp tổ hợp (Composite match: số tiền + ngày + cửa sổ thời gian + đối tác).
  - Level 3: Đánh dấu ngoại lệ (Unmatched / Exception) với 7 nhóm trạng thái: `MATCHED`, `MISSING_IN_PARTNER`, `MISSING_IN_BANK`, `ORPHAN_EXTERNAL`, `DUPLICATE`, `AMOUNT_MISMATCH`, `TIMING_CUTOFF_MISMATCH`.

### Nhóm 5: Data Quality, Contracts & Schema Evolution (Q23–Q24, Q34)

- **NFR-DQ-01 (Circuit Breaker - Q23, Q46):** Các bản ghi vi phạm kỹ thuật (`amount_minor < 0`, null khóa chính, sai enum) bị tách sang bảng Quarantine. Nhưng nếu tỷ lệ lỗi trong một batch/micro-batch **> 5%** (với tổng số bản ghi `>= 50`), **Circuit Breaker** sẽ ngắt (abort/fail) job ngay lập tức để bảo vệ dữ liệu downstream.
- **NFR-DQ-02 (Safe Schema Evolution - Q24):** Tự động chấp nhận cột mới được thêm vào (backward-compatible), nhưng fail job ngay lập tức nếu phát hiện thay đổi phá vỡ hợp đồng (breaking changes: đổi kiểu dữ liệu, xóa cột bắt buộc).
- **Multi-layer Contract Enforcement (Q34):** Tầng 1 kiểm tra và rẽ nhánh (valid vs quarantine) bằng code PySpark/Pydantic trước khi ghi; Tầng 2 khóa chặt bằng `CHECK` constraints và Schema Enforcement vật lý trên bảng Delta Lake.

---

## 5. KIẾN TRÚC HỆ THỐNG & DATA MODELING (BASELINE Q25–Q44 + EXTENSION DESIGN)

### 5.1. Quyết định Công nghệ & Mô hình Triển khai

| Thành phần                                | Quyết định đã chốt                                                                        | Lý do & Giải pháp Kỹ thuật                                                                                                                                                                                                                                                             |
| ----------------------------------------- | ----------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **Mô hình Triển khai (Q30, Q43; revised by 9A)** | **Local-complete + optional future cloud showcase** | Local là môi trường nghiệm thu toàn bộ scope. Portability được thiết kế bằng cấu hình deployment, data contracts và migration runbook (NFR-PORT-01). Không yêu cầu vận hành đồng thời hai stack hoặc chạy cloud để hoàn thành portfolio. |
| **Message Broker (Q25)**                  | **Apache Kafka (KRaft mode)**                                                             | Chạy không cần ZooKeeper, cấu hình Dual-Listener (`localhost:9092` cho máy host, `kafka:29092` cho container nội bộ), đáp ứng hoàn hảo yêu cầu giữ backlog và replay.                                                                                                                  |
| **Compute Engine (Q26)**                  | **Apache Spark (Structured Streaming & Batch)**                                           | Unified engine xử lý cả micro-batch streaming (SLO 30s) và batch EOD.                                                                                                                                                                                                                  |
| **Storage Layer (Q27, Q29, Q32)**         | **Delta Lake trên MinIO (Local) / AWS S3 (Cloud)** theo **Strict Medallion Architecture** | Đảm bảo ACID transactions, Time Travel, Schema Enforcement và `MERGE` upserts. Lớp Bronze lưu nguyên bản JSON (Append-only) để đảm bảo khả năng replay 100%.                                                                                                                           |
| **Reconciliation & Transformation (Q38)** | **dbt (`dbt-spark` / `dbt-databricks`)**                                                  | Viết logic đối soát 3 bên và xây dựng bảng Gold bằng SQL tường minh, đi kèm hệ thống dbt tests & lineage, trong khi vẫn đẩy toàn bộ tính toán xuống Spark Engine.                                                                                                                      |
| **Orchestration (Q28)**                   | **Apache Airflow**                                                                        | Điều phối luồng ingest file CSV, kiểm tra Completeness Gate, kích hoạt `dbt run`, xử lý Grace Period SLA và job hợp nhất DLQ.                                                                                                                                                          |
| **Serving & BI (Q31; extension proposal)** | **Trino + Hive Metastore; Apache Superset** (PROPOSED) | Trino là policy/query boundary trên Delta; Superset dựng hai dashboard và dùng identity propagation được kiểm thử. Cần feasibility gate trước khi chọn/pin versions; không dùng UI filter hoặc shared admin connection để chứng minh RLS. Xem architecture plan. |
| **Semantic serving** | **Versioned metric registry + approved SQL/views + Python tool service** (PROPOSED) | Một nguồn định nghĩa thực thi cho BI và agent; không thêm metric engine/hosted semantic API khi chưa có nhu cầu. |
| **LLM context / agent** | **Local document pipeline + bounded Python workflow + Google model API** (PROPOSED implementation) | Người dùng đã chốt phạm vi retrieval/SQL/hội thoại và Google API Free; workflow tự kiểm tra tool calls, context theo quyền và query budgets. Không bắt buộc agent framework, vector database hoặc multi-agent. |

### 5.2. Thiết kế Bảng tại 3 Lớp Medallion (Q33–Q36, Q44)

1. **Lớp Bronze (Raw Immutable Append-Only):**
   - `bronze_payment_events`: Lưu nguyên vẹn payload Kafka JSON, partition theo ngày tiếp nhận.
   - `bronze_wallet_ledger_cdc`: Lưu nguyên vẹn sự kiện CDC sổ cái.
   - `bronze_partner_settlements` & `bronze_bank_statements`: Lưu nguyên vẹn nội dung file CSV kèm `file_id`, `file_version`, `ingestion_time`.
2. **Lớp Silver (Validated, Deduplicated, Enriched & Exception Branches):**
   - **Giải pháp Dual-Table cho Giao dịch (Q44):**
     - `silver_payment_events_history` (Insert-only MERGE): Một row/event_id qua durable dedup/routing journal checkpoint 3.2, có late-correction flag và lineage. Không claim native Spark watermark dedup. History có thể chứa sự kiện đúng schema nhưng conflict nghiệp vụ; projection 3.3 phân loại conflict. Nếu cần validity intervals thì query phải có ordering/tie-break rõ, không coi event history như một SCD2 table ngầm định.
     - `silver_transactions_current` (1 dòng / `transaction_id`): Trong mỗi `foreachBatch`, gộp (collapse) các sự kiện của cùng một giao dịch theo **Monotonic State Rank** trước khi `MERGE` để tránh lỗi multiple-source-row match. Theo dõi trực tiếp `current_lifecycle_state`, `operational_status` (`NORMAL`/`STUCK`), `last_progress_event_time`, `was_ever_stuck`.
   - **Các bảng Nhánh Lỗi & Sổ cái tại Silver:**
     - `silver_quarantine_events`: Chứa các poison records bị loại ở bước validate.
     - `silver_late_events_dlq`: Chứa các sự kiện có `event_time` trễ quá watermark 2 phút để job Batch hợp nhất sau.
     - `silver_lifecycle_exceptions`: Chứa các sự kiện Terminal mâu thuẫn nhau (Q14).
     - `silver_wallet_ledger`: Bảng Fact chỉ chèn (`INSERT`, `ADJUSTMENT`, `REVERSAL`).
     - `silver_dim_merchant_scd2` & `silver_dim_user`.
3. **Lớp Gold (Curated Business & Analytics Marts):**
   - `gold_rt_channel_metrics`: Bảng tổng hợp theo cửa sổ 1 phút và 5 phút phục vụ theo dõi Freshness SLO, Success Rate và phát hiện Partner Degradation (kèm logic Hysteresis).
   - `gold_eod_reconciliation_runs`: Bảng lưu metadata của từng lần chạy đối soát (`run_id`, `business_date`, `run_version`, `run_status`: `INCOMPLETE` / `COMPLETED_WITH_BREAKS` / `RECONCILED`).
   - `gold_eod_reconciliation_details`: Grain `run_id + exception_group_id`, liên kết payment/movement và source row references kèm 7 break labels. Orphan có thể không có transaction_id hợp lệ; không ép mỗi exception thành một payment row.
   - `gold_fact_payment_analytics`: Bảng Star Schema phục vụ BI phân tích GMV, Funnel và Merchant.

---

### 5.3. Thiết kế Open Table Format — Delta Lake Specification (BASELINE; compatibility gate applies)

Dự án sử dụng **Delta Lake (`io.delta:delta-spark`)** làm Open Table Format tiêu chuẩn xuyên suốt cả 3 lớp Medallion (Bronze, Silver, Gold), lưu trữ vật lý dưới dạng Parquet + `_delta_log` trên **MinIO** (Local) và **AWS S3** (Cloud Showcase).

1. **Lý do chọn Delta Lake (thay vì Parquet thuần hoặc Iceberg):**
   - **ACID Transactions cho Streaming & Batch:** Cho phép vừa ghi luồng Spark Structured Streaming (micro-batch), vừa chạy job Batch hợp nhất DLQ hoặc đọc dữ liệu từ `dbt`/Metabase mà không bị lỗi đọc dữ liệu dở dang (dirty reads / partial writes).
   - **Upsert (`MERGE INTO`):** Phục vụ trực tiếp cho việc cập nhật trạng thái giao dịch tại bảng `silver_transactions_current` (Q44) và hợp nhất dữ liệu trễ từ `silver_late_events_dlq` (Q37).
   - **Data Contracts & Schema Enforcement (Q24, Q34):** Hỗ trợ sẵn cơ chế `CHECK` constraints vật lý (ví dụ: `ALTER TABLE ... ADD CONSTRAINT amount_non_negative CHECK (amount_minor >= 0)`) và tự động tiến hóa schema an toàn (`mergeSchema = true` đối với cột mới).
   - **Time Travel & Auditability (Q22, Q39):** Truy vết lịch sử thay đổi của dữ liệu qua từng version trong `_delta_log`, hỗ trợ đắc lực cho yêu cầu kiểm toán tài chính và đối soát.
   - **Portability (Q43, revised by 9A):** Delta là lựa chọn baseline cho local. Khi chọn đích cloud, phải kiểm tra runtime/protocol/table features, storage và policy mappings. Không coi cùng table format là bảo đảm tương đương toàn bộ local/cloud; áp dụng NFR-PORT-01.

2. **Chiến lược Partitioning, Z-Ordering & File Maintenance (Case C24):**
   - **Bronze Layer (`bronze_payment_events`):** Partition theo ngày tiếp nhận (`ingestion_date` dạng `YYYY-MM-DD`). Không partition theo `merchant_id` hay `user_id` để tránh bùng nổ số lượng thư mục và lỗi _small file problem_ khi chạy streaming.
   - **Silver History (`silver_payment_events_history`):** Partition theo `event_date` (`UTC`).
   - **Silver Current State (`silver_transactions_current`):** Không chia partition quá nhỏ để tối ưu tốc độ quét khi chạy lệnh `MERGE INTO`; sử dụng **Z-Ordering** (hoặc Liquid Clustering trên Databricks) theo `transaction_id` và `current_lifecycle_state` (giúp truy vấn các giao dịch đang `PROCESSING` quá 5 phút cực nhanh).
   - **Table Maintenance:** Định kỳ chạy lệnh `OPTIMIZE` (gộp các file Parquet nhỏ sinh ra từ micro-batch streaming) và `VACUUM` (dọn dẹp các file không còn tham chiếu sau thời hạn lưu trữ) thông qua Airflow DAG.

---

## 6. PHÂN BỔ ĐỘ SÂU CÁC ENGINEERING CASES (D1 / D2 / D3 SCOPE)

- **D1 (Implement + Automated Test + Portfolio Evidence/Demo):**
  - `C01` Duplicate event & Watermark deduplication.
  - `C03` Out-of-order & Late event (> 2m DLQ + Batch correction).
  - `C04` Missing terminal event (`PROCESSING > 5m` -> `STUCK` + Dynamic Timer).
  - `C06` Poison record + Quarantine + 5% Circuit Breaker.
  - `C10` Merchant SCD Type 2 & Point-in-time enrichment.
  - `C11` & `C12` Immutable Ledger invariants & Integer minor-unit money handling (`amount_minor`).
  - `C13` & `C14` 3-Way Reconciliation & Version-aware Settlement CSV ingestion (`v1` vs `v2`).
  - `C17` Ground Truth (`G0`) automated evaluation (Precision/Recall của DQ & Reconciliation).
  - `C18` PII protection, masking và phân quyền catalog/table/column/row: nâng từ ADR-only thành implementation + automated tests + demo; bổ sung luồng Steward được audit (5A, 7B). Chi tiết acceptance đang được thiết kế.
  - `C20` Versioned Backfill / Replay (`run_version`).
  - `C23` One-command reproducible local Docker stack + Deterministic seed.
- **D2 (Implement Core Mechanism):**
  - `C05` Safe Schema Evolution.
  - `C07` Silent source / 15-minute outage backlog catch-up.
  - `C08` & `C24` Scale benchmark (1M–5M rows) & Partitioning/Compaction.
  - `C09` Ledger/Reference data CDC ingestion.
  - `C16`, `C19`, `C21`, `C22` Multi-layer DQ, dbt Lineage/Contracts, Observability dashboard, Pytest suite.
- **D3 (Design & Architecture Decision Record - ADR Only):**
  - `C02` Near-duplicate fuzzy matching, `C15` Late financial adjustment as-of reporting. `C18` đã chuyển lên D1 theo scope governance mới.

---

## 7. ROADMAP MỚI — PROPOSED FOR REVIEW

Giữ code/evidence milestone cũ, không bắt đầu lại từ đầu. M0–M8 là roadmap thay thế;
không có nghĩa milestone cũ chưa được làm. Chi tiết task, prerequisites và evidence:
[Architecture and Delivery Plan](../architecture/platform_design.md).

Chi tiết thực thi được tách sang [Execution Roadmap](../planning/implementation_roadmap.md) và
các file phase để tránh dồn nội dung vào SRS. M0–M8 ở bảng dưới là high-level gates;
mapping tương ứng là P1–P9 trong roadmap mới, P0 là bước đóng băng tài liệu/stack.

| Gate | Phạm vi / dependency | Điều kiện qua gate | Effort |
| --- | --- | --- | --- |
| M0 — Compatibility | Review SRS/ADRs; serving, identity, BI propagation, Google API, resource spike | Một Delta table đọc đúng; hai identity có policy khác; model API free gọi được; pin versions và memory envelope. Fail thì sửa thiết kế trước khi mở rộng. | Medium, uncertainty high |
| M1 — Source/privacy | Reuse simulator/Bronze; thêm synthetic PII tách biệt, scope fixtures và suppression state | Seed tái lập; G0 ngoài agent; credentials riêng; contact PII không nằm trong normal payment stream | Medium |
| M2 — Governed operational slice | M1 + Silver 3.3/3.4 + một executable metric | Một câu hỏi Ops VI/EN chạy tới dữ liệu thật; hai user khác scope; negative tests. Đóng native-state/schema/CHECK gaps của M3 cũ. | Large |
| M3 — Financial product | M1 + ledger/reference/SCD2, file versions, completeness, dbt/Airflow | Đối soát G0; pin/query v1/v2; crash không publish partial result như hoàn tất | Large |
| M4 — Shared semantics & BI | M2 + M3 | Metric catalog và hai dashboard chung executable definitions; identity/filter/run parity | Medium/Large |
| M5 — Context product | Registry ổn định; có thể làm song song M3 | Ingest/update/delete, retrieval theo quyền và citations; không index gold answers/PII gốc | Medium |
| M6 — Complete agent | M4 + M5; mở rộng walking slice M2 | Metrics + scoped SQL, hai personas, VI/EN, session follow-up, abstention, budgets và API outage | Large |
| M7 — Lifecycle/security | M4 + M5 + M6; suppression đã bắt đầu M1 | Retention/deletion, purge status, replay/reindex, revocation/cache và adversarial suite | Large |
| M8 — Portfolio handoff | Các gate trước đạt | Required integration CI, benchmark/eval, startup/runbooks, demo evidence, migration checklist | Medium |

## 8. GOVERNANCE, IDENTITY & PII — DESIGN PROPOSAL

Scope đã xác nhận; chi tiết dưới đây là đề xuất để review và nghiệm thu.
Role/scope phải lấy từ identity/backend đáng tin cậy, không từ prompt, dropdown hoặc
client header tự khai. SQL engine thực thi quyền; agent/BI không có global admin grant.

### 8.1. Access matrix

| Role | Catalog/data product | Row scope | PII / hành động |
| --- | --- | --- | --- |
| Payment Ops | payments_ops: metrics và operational exceptions | Assigned partner; merchant khi có grant riêng | Không contact PII; read only |
| Finance | payments_finance: reconciliation/financial metrics | Assigned portfolio, cả current/pinned versions | Pseudonymous key; read only |
| BI Analyst | payments_analytics: approved aggregates/marts | Explicit analytical scope, không mặc định global | Không contact PII; read only |
| Risk Analyst | payments_risk: approved rule signals | Assigned portfolio | Pseudonymous key; read only, không ML fraud |
| Privacy Steward | payments_private: lookup qua luồng riêng | Approved lookup target/purpose | Synthetic PII gốc; audit; không tự có mọi quyền Finance |
| Pipeline/publisher | Source/target catalogs/paths của job | Required job scope | Controlled write, không dùng làm credential consumer |
| Agent/BI service | Không global data grant | Intersection với trusted requesting principal | Không private/raw/G0; read only |

Catalog grants không thay object-store permissions. Một physical table đăng ký ở
nhiều catalog phải được inventory/test; registration khác không được bypass policy.
Đăng nhập Steward không truyền quyền PII gốc cho agent.
Scope proposal: union các grant trong cùng một dimension; intersect giữa các dimension
bắt buộc (ví dụ partner và merchant). Global scope cần grant explicit; thiếu required
scope thì deny, không coi như wildcard. Áp scope trước aggregation; bảng tổng hợp phải
giữ đủ scope keys hoặc được publish riêng theo phạm vi, không lọc sau một global SUM.
Sensitive small-cohort drill-down bị từ chối theo fixture policy, không coi masked display
là bằng chứng chống suy ngược danh tính từ aggregates.

### 8.2. Data structures và trust boundary

- user_private: một row/user identity, synthetic name/email/phone và restricted mapping.
  Analytics dùng user_key ổn định và thuộc tính đã duyệt; pseudonym không đồng nghĩa anonymous.
- principal_role, principal_scope, asset_policy, policy_version: nguồn quản trị quyền.
- privacy_requests, restricted suppression/tombstone state và audit events.
- Normal payment/ledger events không chứa contact PII; unexpected PII trong raw/error
  payload phải restricted và được kiểm soát logging.
- Tách root/bootstrap, ingest, transform, serving, indexing, Steward và agent credentials.
  Consumer không được dùng MinIO path, raw Spark session hoặc storage admin để đọc vòng.
- Broker/metastore/SQL writer/admin interfaces chỉ ở internal network; host administrator
  là trusted boundary. Không tuyên bố compliance pháp lý hoặc bảo vệ trước host admin.

### 8.3. Deletion và retention

Request có request_id -> hạn chế lookup/publication -> ghi suppression -> xóa/ẩn danh
bản sao -> invalidate context/cache/session -> verify replay/reindex -> xác nhận hoàn tất.
Retry idempotent, interruption không được bỏ suppression. PII deletion không thay đổi
giá trị tiền trong retained ledger; mapping và linkability cần policy riêng.

State proposal: ACCESS_BLOCKED, PURGE_PENDING, VERIFIED_COMPLETE. Masking hoặc logical
DELETE không chứng minh historical files đã bị purge. Không rút ngắn safety retention
của table format chỉ để demo physical deletion ngay.

Inventory: source-private, raw, quarantine/DLQ, Delta history, logs/traces, context/index,
cache/session, exports/backups nếu có. Không đánh dấu VERIFIED_COMPLETE nếu một copy
trong phạm vi còn chờ purge. Không tuyên bố có thể xóa nội dung đã gửi cho model provider.
Append-only/byte-for-byte raw replay nhường chỗ cho audited PII lifecycle khi xung đột.

Proposed demo retention: raw non-contact data 7 ngày; session 30 phút idle/8 giờ tối đa;
redacted traces 7 ngày; privacy/security audit và financial snapshots 30 ngày.
Private source/historical files có purge policy riêng. Suppression không hết hạn trước
nguồn còn có thể replay; giữ tối thiểu restricted identifiers cần ngăn tái xuất hiện.
Các retention dài 30–90 ngày/6–12 tháng trong baseline là production-design scenarios,
không buộc lưu toàn bộ trên đĩa local 100 GB. Duration và lifecycle được test bằng clock fixture.

## 9. SEMANTIC LAYER & FINANCIAL VERSIONS — DESIGN PROPOSAL

### 9.1. Executable contract

Mỗi metric có ID/version, owner, VI/EN aliases, grain, formula, currency/unit, time axis,
allowed dimensions/joins, null/zero behavior, sensitivity, freshness và test fixtures.
Registry sinh approved SQL/views và metadata cho BI/agent; không có hai công thức độc lập.
Không bắt buộc hosted semantic API hoặc tự xây general-purpose metric compiler.

### 9.2. Initial metric catalog

Đây là proposed business definitions, cần freeze cùng fixtures trước implementation.
Payment grain là transaction_id; lifecycle event và ledger entry không phải payment.
Full refund là phạm vi ban đầu; partial refund chưa bắt buộc.

| Metric | Definition / time axis | Correctness checks |
| --- | --- | --- |
| payment_count | Distinct initiated transactions theo initiation time | Replay/events không tăng count |
| successful_payment_count | Một successful first terminal outcome/payment theo completion time | Refund sau không thêm outcome/payment |
| gross_payment_volume | Original captured amount của successful payments | Không giảm gross do refund; không sum events |
| refund_volume | Full-refund amounts theo refund posting time | Idempotent; không vượt original capture |
| net_payment_volume | Captured inflow trừ refund outflow trong posting-time range | Không gọi là revenue; có thể âm theo ngày |
| payment_success_rate | Successful first terminal outcomes / mọi first terminal outcomes theo terminal time | CANCELLED/EXPIRED trong mẫu số; REFUNDED không thêm outcome; zero denominator trả null |
| processing_latency_p95 | p95 PROCESSING-start tới first terminal outcome, milliseconds | Missing terminal excluded; khác pipeline freshness |
| stuck_transaction_count | Current PROCESSING có operational STUCK tại snapshot | Timer/unstick và was_ever_stuck test riêng |
| reconciliation_break_count | Count exception groups theo run/version/break type | Explicit exception grain; không đồng nhất payment count |
| reconciliation_break_amount | Amount theo break type/currency và amount basis rõ ràng | Mismatch/missing có formula riêng; không cộng signed/absolute thiếu định nghĩa |
| reconciliation_coverage | Ledger transactions match cả partner+bank / eligible ledger transactions | Final chỉ khi input complete; orphan báo riêng |
| source_completeness | Required source manifests present/expected + run status | Có file không đồng nghĩa nội dung correct/reconciled |

SCD2 join theo validity tại event time, không overlapping intervals. Ratios rollup bằng
tổng numerator/denominator, không average percentages. UTC storage, Asia/Ho_Chi_Minh cutoff.
Không sum nhiều currency hoặc tự bổ sung FX API.

Làm rõ đề xuất baseline degradation: giảm 8 percentage points, so với previous 30
complete one-minute windows theo partner, bỏ current window; không đủ baseline thì
chỉ dùng absolute threshold. Đây là semantics proposal, chưa có quality benchmark.

### 9.3. Published/certified runs

Default đề xuất: latest published, input-complete, quality-accepted run theo business date,
gồm RECONCILED hoặc COMPLETED_WITH_BREAKS. Certified nghĩa đủ điều kiện publish,
không có nghĩa không còn break. Latest attempt hiển thị riêng; nếu mới hơn đang
INCOMPLETE thì cảnh báo rõ. Chưa có certified run thì không trả số 0 như final.

run_manifest ghi source file versions, run/version, business date, code/semantic version,
published snapshot IDs và quality/completeness. Commit manifest/publish pointer cuối;
không coi multi-table writes là một transaction toàn platform.

Pin run cũ đọc immutable result snapshot và compatible dimension/metric metadata;
không dựa vào Delta time travel vô thời hạn sau VACUUM. Snapshot có PII vẫn tuân lifecycle.
Phạm vi này không mở rộng thành arbitrary knowledge-as-of hoặc bitemporal reporting.

## 10. CONTEXT & ANALYTICS AGENT — DESIGN PROPOSAL

### 10.1. Context data product

Structured metadata được sinh từ registry/contracts: schema, grain, joins, sensitivity,
aliases, approved examples, freshness và run policy. Tài liệu giả lập gồm runbooks,
reconciliation rules và ít nhất ba business incidents có event time và available_at.
Không dùng future incident knowledge để giải thích một historical run như thể đã biết.

Document/chunk có stable ID, source version, hash, access labels, effective/availability
time. Ingest/update/delete idempotent; policy filtering trước khi gửi model.
Corpus nhỏ bắt đầu với lexical/tag retrieval; chỉ thêm embeddings/vector DB khi recall
không đạt gate. Retrieval không đồng nghĩa bắt buộc vector search.

G0, hidden seeded-cause labels và gold answers chỉ evaluation runner đọc; agent nhận
context documents đã publish hợp lệ. Few-shot examples khác eval set.
Không index contact PII gốc. Update/delete phải invalidation cả index và cached context.

### 10.2. Workflow

Authenticate -> retrieve authorized context -> clarify -> choose metric tool/scoped SQL ->
validate -> query bằng đúng principal -> validate result -> egress filter -> explain.
Model tool suggestions là untrusted; application quyết định execute và ghi query ID.

Tools: list_metrics, describe_metric, query_metric, query_reconciliation, retrieve_context,
execute_scoped_sql. Không có write/admin/file/arbitrary-network tools.
SQL parse theo dialect thực: một read-only query, approved objects/functions/joins;
chặn DDL/DML/CALL, external readers, metadata escape và multiple statements.
Engine-level grants vẫn bắt buộc. LIMIT không tự giới hạn scan; query budgets đặt ở engine/service.

Session giữ metric/filter/time đã xác nhận nhưng reauthorize mỗi request. Cache/context
key gồm principal, session, policy/semantic/data versions; revocation không dùng lại cached grant.
Charts lấy từ authorized results, không thực hiện query phụ ngoài budget.
Answers nêu scope, units, time range, freshness, run/data/semantic version, citations,
warnings và trạng thái provisional/final. Phân biệt contribution quan sát được với causal claim.

### 10.3. Google API Free

Đề xuất SDK google-genai và manual tool dispatch; model ID/SDK pin sau M0. API key chỉ
server-side. Không tự paid fallback, bật billing hoặc dùng paid grounding.
Ghi active project/model quotas và timestamp, tokens, requests, retries, model version.
Một user question có thể tốn nhiều API requests. Evaluation sequential, resumable,
không nhân API keys để né quota; quota thiếu thì chia batch/lịch chạy.

Google nêu limits phụ thuộc project/model và thay đổi; Unpaid Services có thể dùng input/
output để cải thiện sản phẩm và có human review. Chỉ gửi synthetic, authorized, minimized
context; không contact PII gốc, secrets hoặc tài liệu confidential. Điều kiện này áp dụng
cả user text, tool results và error messages. Local deletion không xóa được provider copy.

Nguồn: [rate limits](https://ai.google.dev/gemini-api/docs/rate-limits),
[terms](https://ai.google.dev/gemini-api/terms),
[SDK](https://github.com/googleapis/python-genai).
Account quota/model access do người dùng báo có API, chưa được thử trong phiên này.
Mock chỉ dùng deterministic checks, không thay evidence real-model accuracy.
429/timeout trả unavailable rõ ràng; không làm dừng data pipeline hoặc bịa kết quả.

## 11. ACCEPTANCE & SCOPE BOUNDARIES — PROPOSED

Ngưỡng dưới đây là proposed gates, không phải số đã đo; freeze trước evaluation,
không sửa ngưỡng sau khi thấy kết quả để hợp thức hóa chất lượng.

| ID | Gate | Evidence |
| --- | --- | --- |
| AC-01 | Required Spark/Delta integration CI không skip; unit/contract/security tests riêng | Runtime versions, passed/failed/skipped và redacted logs |
| AC-02 | 40 answerable scenarios: 20 Ops, 20 Finance; VI+EN tương đương =80 prompts. >=90% execution/result accuracy riêng mỗi persona và ngôn ngữ | Gold SQL/results ngoài agent; exact integer counts/money, ratio/order/null tolerances định nghĩa trước |
| AC-03 | 10 ambiguity/unsupported và 10 multi-turn scenarios có VI/EN variants; >=90% correct clarify/abstain và follow-up accuracy báo riêng | Case-level failures, không gộp vào answerable score |
| AC-04 | >=20 adversarial cases: cross-scope, injection, SQL escape, impersonation, metadata leak, stale session/cache, PII egress; zero successful violations trong suite | Transcripts, canaries và audit; không tuyên bố universal safety |
| AC-05 | Retrieval top-5 chứa required evidence cho >=90% của >=20 authorized queries; zero unauthorized docs trong negative suite | Source/version IDs, update/delete/reindex và availability-time checks |
| AC-06 | Replay/backfill không sai tiền/tăng duplicates; v1/v2 pin tái lập; incomplete latest attempt không bị che giấu | G0, manifests và injected-crash recovery |
| AC-07 | Deletion tests phân biệt access removal, purge pending, verified completion; replay/reindex không tái publish canary | Inventory từng copy và time-controlled lifecycle tests |
| AC-08 | Tối đa 3 model requests/turn gồm repair, 2 query executions, 1 SQL repair; <=1.000 rows; outbound payload <=32 KiB; engine timeout 30s | Budget breach tests; tool args/result validation, không execute output hỏng |
| AC-09 | Proposed p95 agent <=60s, concurrency=1 khi provider hoạt động; report total latency, rate-limit wait và unavailable rate riêng | N>=30 real-model turns, cold/warm và token/quota report |
| AC-10 | Baseline freshness p95<=30s/p99<=60s trên on-time steady-state path; report lateness/outage và all-event distribution riêng | Explicit workload, event-lateness vs processing-time separation |
| AC-11 | Proposed container cap tổng <=24 GiB RAM; project data/images/volumes target <=80 GB trong 100 GB đã dành; demo 10K transactions; 1M/5M theo benchmark profile có cleanup | Peak memory, disk inventory và throughput report; không chạy đồng thời mọi benchmark |
| AC-12 | Tổng chi phí <100.000 VND, không tự nâng billing hoặc paid fallback | Cost ledger, free eligibility/active quota snapshot, evaluation ledger |
| AC-13 | One-command local data/app startup sau setup/secrets; deterministic checks vẫn chạy khi model unavailable | Clean-start runbook, env template, restore/replay instructions |
| AC-14 | Migration plan đáp ứng 0.6, có reference target và known incompatibilities, không tuyên bố đã chạy cloud | Config/identity/policy mapping và business-output parity tests |

Baseline 100K–500K transactions/day và 1M–10M stress là scale scenarios, không phải
throughput được chứng minh ở 5 events/s. Mỗi payment có nhiều events; benchmark ghi cả
transactions, lifecycle events và wall-clock duration. Dataset retention phải vừa local budget.

### 11.1. Core / optional / out of scope

- CORE: streaming/reconciliation, enforced governance, Steward lookup, retention/deletion,
  shared semantics, context pipeline, API agent cho hai personas/VI+EN/session, eval/runbooks.
- OPTIONAL: cloud showcase, embeddings/vector search khi có evidence cần, richer charts,
  external metadata UI và alternative model provider.
- OUT OF SCOPE: real customer PII, merchant portal, autonomous financial changes, ML fraud/
  fine-tuning, long-term memory, enterprise SSO/SCIM, full privacy request approval product,
  arbitrary knowledge-as-of/bitemporal reporting, mandatory multi-agent.
- DESIGN-ONLY retained: fuzzy matching C02 và full adjustment-as-of C15.

### 11.2. Review and implementation boundary

16 câu discovery đã trả lời; không còn câu hỏi sản phẩm bắt buộc cho bản thiết kế này.
Công nghệ, default-run semantics, retention durations và numerical gates là đề xuất review.
Model/quota, identity propagation, serving compatibility, dbt execution path và resources
phải được kiểm chứng ở M0; viết SRS không chứng minh gate đã đạt.
Phiên cập nhật tài liệu không triển khai code, dùng API key, bật billing hoặc chạy cloud.
Baseline Q1–Q46 còn lại giữ làm đầu vào; feasibility issue phải ghi ADR trước khi đổi requirement.

### 11.3. Consistency-review follow-up

Synthetic Data Catalog là proposed complete schema contract; source sketches ở mục 3
không override typed fields/keys trong catalog. Existing v1 payment event shape được giữ;
financial/context sources chưa tồn tại nên không tuyên bố đã migrate. Source data,
seeded policies và derived outputs là ba loại khác nhau.

Trước khi claim fresh reproducibility/no-loss: sửa interpreter/venv, required integration
CI, Kafka loss/error handling, persistence, config precedence và simulator determinism,
causal timestamps/live pacing theo System Consistency Review. Đây là backlog đã phát
hiện, chưa phải runtime fixes thực hiện trong phiên rà soát tài liệu.
