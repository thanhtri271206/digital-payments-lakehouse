# [Milestone ID] — [Tên checkpoint]

> Template: write the finished note in Vietnamese. Replace brackets with actual work;
> omit only a genuinely inapplicable item and explain why. Do not copy planned results.

## 1. Mục tiêu, phạm vi và trạng thái

- Milestone/task IDs; điều kiện đầu vào; việc đã làm và việc chưa làm.
- Evidence/session record; phân biệt verified, historical, planned và blocked.

## 2. Nền tảng lý thuyết

Giải thích các khái niệm cần để hiểu checkpoint, quan hệ giữa chúng và vì sao chúng
quan trọng trong payments lakehouse. Phân biệt các khái niệm dễ nhầm; dùng ví dụ nhỏ
hoặc sơ đồ khi hữu ích. Không chỉ liệt kê định nghĩa.

## 3. Luồng thực thi và kết quả

Mô tả input -> các bước xử lý -> output, grain/keys/state/time boundaries liên quan.
Giải thích normal path, failure/retry path và các assumptions đã dùng.

## 4. Giải thích code/config thực tế

Liên kết file/symbol đã tạo hoặc sửa; giải thích đoạn trọng yếu bằng excerpt ngắn,
control flow, data structures và cú pháp mới. Cho biết lý do cấu trúc code này phục vụ
requirement nào. Nếu không sửa runtime code, nói rõ và giải thích artifact/helper thực tế.
Không trình bày pseudocode/planned modules như code đã chạy.

## 5. Vấn đề quan sát được và quyết định engineering

Với mỗi vấn đề quan trọng: triệu chứng -> evidence -> nguyên nhân -> cách xử lý ->
test xác nhận. Ghi quyết định, invariant cần giữ, chi phí/độ phức tạp và điều kiện xem xét lại.

## 6. Trade-offs và alternatives

| Lựa chọn | Lợi ích | Hạn chế/chi phí | Vì sao chọn hoặc chưa chọn |
| --- | --- | --- | --- |
| Giải pháp đã dùng | ... | ... | Gắn requirement/evidence |
| Alternative hợp lý nếu có | ... | ... | Nêu trường hợp nó phù hợp hơn |

Không thêm alternative vô nghĩa chỉ để lấp bảng. Nếu không có lựa chọn thay thế đáng
kể, giải thích ngắn điều đó thay vì tạo bias.

## 7. Kiểm thử và giới hạn

| Command/check | Expected | Observed / exit / pass-fail-skip | Ý nghĩa và giới hạn |
| --- | --- | --- | --- |
| Actual command | ... | ... | Real runtime, mock, docs-only, historical hay blocked |

Nêu failure injection/regression nếu có. Test chưa bắt đầu hoặc bị skip không phải pass.
Giải thích phần chưa được chứng minh và ảnh hưởng đến milestone/phase status.

## 8. Câu hỏi phỏng vấn và câu trả lời thuyết phục

Thông thường chọn 3–5 câu sát checkpoint; trả lời trực tiếp rồi giải thích cơ chế,
đánh đổi, evidence và giới hạn. Không chỉ đưa câu hỏi hoặc nói "hãy tự trả lời".

### Câu hỏi 1 — [Khái niệm/thiết kế]

**Trả lời mẫu:** [Gắn bài toán, giải pháp, lý do và điều kiện đúng.]

### Câu hỏi 2 — [Failure/recovery/correctness]

**Trả lời mẫu:** [Nêu failure path và evidence thực tế; không hứa exactly-once chung chung.]

### Câu hỏi 3 — [Trade-off/alternative]

**Trả lời mẫu:** [Giải thích tại sao chọn và lúc nào alternative tốt hơn.]

## 9. Keywords và tài liệu tìm hiểu thêm

- Keywords tiếng Anh/Việt theo nhóm concept, implementation và failure mode.
- Primary documentation links đã dùng, version/closest-version note nếu có.
- Không đưa secrets hoặc dữ liệu riêng tư vào documentation queries.

## 10. Tự kiểm tra và bước tiếp theo

Một bài tập nhỏ nếu hữu ích; next milestone, prerequisites và dấu hiệu hoàn thành.
Việc có bài tập không tự tạo blocker hoặc yêu cầu người dùng trả lời trước khi agent
tiếp tục một objective lớn hơn đã được giao.
