# Mentor setup — Tiếp nối phiên làm việc và tổ chức tài liệu

## 1. Mục tiêu và phạm vi

Chuẩn bị workflow để một agent mới hiểu dự án, chọn đúng batch, kiểm thử trung thực
và giải thích sau khi làm. Đây là thay đổi công cụ/tài liệu; chưa khôi phục Python,
chưa triển khai P1.1 và chưa gọi model API. Roadmap vẫn ở phase P1.

## 2. Nền tảng lý thuyết

LLM session mới không nên dựa vào việc nhớ toàn bộ hội thoại cũ. Cần một entrypoint
nhỏ, state handoff ngắn và các nguồn có thẩm quyền: requirements mô tả hành vi,
architecture mô tả thiết kế, roadmap mô tả thứ tự/trạng thái, evidence chứng minh kết quả.
State là cache để resume nhanh, không phải nguồn sự thật thứ hai thay cho code/tests.

Progressive disclosure giúp agent chỉ nạp active phase và phần liên quan. Archive giữ
lịch sử nhưng không được dùng để ghi đè kế hoạch hiện tại. Một test pass cũ không
chứng minh môi trường hôm nay chạy được; trường hợp venv mất base interpreter minh họa điều đó.

## 3. Luồng thực thi

AGENTS.md -> skill mentor -> session-start -> kiểm tra git/runtime và active phase ->
chọn một batch có dependency hợp lệ -> implement/test/review -> evidence và learning
note -> cập nhật phase/roadmap/state -> báo kết quả. Nếu người dùng yêu cầu một
objective lớn, agent tiếp tục qua nhiều batch; review/docs-only không kích hoạt pipeline.

Mặc định continuation là một medium milestone hoặc 2–4 việc nhỏ liên quan, đủ để tạo
kết quả và bài học có ý nghĩa. Đây không phải giới hạn file hay deadline giả.

## 4. Code/config và tài liệu thực tế

- [AGENTS.md](../../../AGENTS.md) định tuyến session mới và giữ các quy tắc project-specific.
- [Skill mentor](../../../.agents/skills/de-project-mentor/SKILL.md) liên kết các workflow;
  nó không copy lại toàn bộ SRS hay stack.
- [session-start.ps1](../../../.agents/scripts/session-start.ps1) chỉ đọc trạng thái,
  đường dẫn và runtime probe; không cài package hoặc bắt đầu công việc.
- [check-docs.ps1](../../../.agents/scripts/check-docs.ps1) kiểm tra local Markdown links
  và milestone identity; lỗi phải được báo nonzero, không tự sửa tiến độ.
- [Project state](../../planning/state/project-state.md) trỏ P1.1 và giữ blocker rõ ràng.
  Workflow yêu cầu đọc code/evidence để xác nhận lại thay vì tin cache vô điều kiện.

Các Markdown source được chuyển theo mapping có kiểm tra source/destination trong
workspace. Links được resolve theo vị trí cũ rồi viết lại tương đối theo vị trí mới;
không đổi tên storage/checkpoint chỉ vì đổi cách xếp tài liệu.

## 5. Quyết định engineering, trade-offs và alternatives

| Quyết định | Lợi ích | Đánh đổi / alternative hợp lý |
| --- | --- | --- |
| Cập nhật skill mentor sẵn có | Một entrypoint, giữ các skill chuyên môn hiện có | Nhiều agent riêng chỉ hữu ích nếu có nhu cầu delegation thật; hiện không bắt buộc |
| State nhỏ + session records riêng | Resume nhanh, history không phình một file | Một log lớn dễ tạo nhanh nhưng khó nạp đúng phần và dễ stale |
| Chia docs theo trách nhiệm | Dễ tìm nguồn có thẩm quyền, không lặp stack khắp nơi | Cần link checker và cập nhật navigation khi move |
| Medium batch + notes | Có kết quả thực tế để học và đủ evidence | Batch quá nhỏ thành tutorial rời rạc; quá lớn khiến review/giải thích quá tải |
| Helpers chỉ đọc | Không vô tình install/reset/call API lúc khởi động | Agent vẫn phải chọn tests và thực thi task; helper không phải autonomous daemon |

Vấn đề quan sát được: .agents bị cấu hình read-only nên cần quyền ghi bổ sung để cài
workflow. State/session records được đặt ở docs/planning/state để các batch sau có
thể ghi tiến độ mà không sửa instructions được bảo vệ. PowerShell execution policy
của máy cũng chặn file script theo mặc định;
các helper có lệnh chạy với policy override chỉ trong process, không đổi policy toàn máy.
Nếu policy vẫn chặn, dùng read-only inspection tương đương; không làm yếu chính sách hệ thống.

Một regression sau cài phát hiện $PSScriptRoot rỗng khi dùng trong default parameter
trên PowerShell 5.1. Cách sửa là tính default root trong phần thân script sau param,
và test cả lệnh không truyền ProjectRoot, không chỉ trường hợp tham số explicit.
Đây là ví dụ vì sao test theo cách người dùng sẽ gọi quan trọng hơn chỉ parse cú pháp.

## 6. Kiểm thử và giới hạn

Verification report được lưu ở [setup review](../../reviews/mentor_workflow_setup.md).
Đọc actual commands/outcomes ở đó. Các check helper/docs không thay cho pytest,
Spark/Delta integration hay live model evaluation. Python validator của skill có thể
bị chặn bởi cùng runtime issue; không được biến điều đó thành kết quả pass.

Kết quả sau cài: cả 7 behavioral cases của helper đều pass; kiểm tra 53 Markdown files,
170 local links, 10 phases và 46 milestone không có lỗi tham chiếu/cấu trúc. Lệnh startup
không truyền ProjectRoot vẫn tìm đúng P1.1, đồng thời báo venv UNAVAILABLE (probe exit 103).
Python skill validator chưa chạy được vì thiếu base interpreter. Các kết quả này chỉ
chứng minh tooling/docs trong phạm vi đã kiểm tra.

## 7. Câu hỏi phỏng vấn và trả lời mẫu

### Tại sao không chỉ lưu toàn bộ hội thoại vào một file?

**Trả lời:** Hội thoại có quyết định cũ và giả định bị thay thế. Tôi tách requirement,
design, progress và evidence; entrypoint chỉ nạp state/active phase rồi kiểm tra code.
Cách này giảm context thừa và giúp truy được lý do một task được coi là hoàn thành,
đổi lại phải duy trì liên kết và đối chiếu state sau mỗi batch.

### Làm sao agent không báo cáo tiến độ sai?

**Trả lời:** DONE phụ thuộc DoD và evidence có timestamp/command/outcome, không phụ thuộc
việc file có tồn tại hay lời kể ở session trước. Required integration không được skip
để che lỗi. Khi venv không khởi động được, trạng thái là blocked trước test collection,
không thể dùng số test pass lịch sử như fresh regression.

### Skill, workflow và script khác nhau thế nào?

**Trả lời:** Skill định nghĩa khi dùng và cách hành xử; workflow mô tả vòng làm việc;
script thực hiện một việc xác định như snapshot hoặc link checking. Việc có các file
này không tạo background agent. Harness phải đọc entrypoint; scripts không tự cài
dịch vụ hay cấp quyền, còn agent chịu trách nhiệm chọn task và kiểm chứng kết quả.

### Vì sao chia công việc thành batch vừa?

**Trả lời:** Batch phải đủ lớn để chứng minh một hành vi và test liên quan, nhưng đủ
nhỏ để learner hiểu code/trade-off và reviewer lần theo evidence. Với objective lớn
đã giao, checkpoint chỉ là điểm báo cáo và học; nó không tạo approval gate cho mọi bước.

## 8. Keywords và bước tiếp theo

Keywords: progressive disclosure, session handoff, evidence-based progress, dependency
gates, idempotent workflow, state cache versus source of truth, context engineering,
read-only preflight, regression versus historical evidence.

Bước tiếp theo của implementation vẫn là P1.1: kiểm tra runtime hiện tại rồi phục hồi
khả năng chạy tests. Chuẩn bị mentor không tự đóng milestone đó hoặc chứng minh stack chạy được.
