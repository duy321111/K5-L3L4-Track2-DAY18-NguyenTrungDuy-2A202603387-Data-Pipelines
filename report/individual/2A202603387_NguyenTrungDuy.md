# Báo cáo cá nhân — Lab 18

## 1. Thông tin

- Họ và tên: Nguyễn Trung Duy
- MSSV: 2A202603387
- Lớp: K5 - L3/L4 - Track2
- Repo bài nộp: `https://github.com/duy321111/K5-L3L4-Track2-DAY18-NguyenTrungDuy-2A202603387-Data-Pipelines`
- Commit được nộp: `8c61dde` (commit code + log bài làm)
- Môi trường chạy: Windows 11, Python 3.12.10, `pytest==8.4.2` (chạy trong `.venv`)

## 2. Tóm tắt cách làm

Mình hoàn thiện 7 hàm TODO (M1–M5) trong [`../../lab/src/template.py`](../../lab/src/template.py) trên dữ liệu LogiX-VN:
- **M1:** So sánh đọc batch với đọc CDC từ WAL để thấy batch bị mất bản ghi xóa cứng và trạng thái trung gian.
- **M2:** Ghi bảng `cod_shipments` và `outbox_events` trong cùng 1 transaction để tránh lỗi dual write, rồi route sự kiện sang Kafka theo `aggregatetype` và key là `aggregateid`.
- **M3:** Viết consumer theo kiểu at-least-once (ghi sink trước, commit offset sau) và chạy 4 lượt đối chứng (Merge/Append × không crash/có crash-replay) để kiểm tra độ chính xác dữ liệu.
- **M4:** Mô phỏng dừng connector làm tăng WAL lag vượt ngưỡng, rồi xử lý bằng heartbeat và drop slot + reclaim WAL.
- **M5:** Viết hàm kiểm tra tương thích ngược `BACKWARD` cho Schema Registry cục bộ.

**Giới hạn mô phỏng:** Bài lab dùng SQLite in-memory để giả lập Postgres WAL, Kafka và Schema Registry nên không có độ trễ mạng, phân tán hay log compaction như hệ thống production thật.

## 3. Kết quả và bằng chứng

- Kiểm tra file khóa: `python lab/tools/check_frozen.py` → `FROZEN OK: 17/17 protected files match.`
- Code: [`../../lab/src/template.py`](../../lab/src/template.py)
- Log core (10/10 passed): [`../../lab/results/pytest-core.txt`](../../lab/results/pytest-core.txt)
- Log edge & FROZEN (18/18 passed): [`../../lab/results/pytest-edge.txt`](../../lab/results/pytest-edge.txt)

### M1 — Delete Visibility
- Lệnh chạy: `.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/autograder -k m1 -q` (2/2 passed).
- Kết quả:
  - Batch chỉ lấy được 9 đơn còn lại, không thấy đơn bị xóa `LX-DEL-001` (`batch_saw_delete = False`) và không thấy trạng thái trung gian `DELIVERY_FAILED` (`batch_saw_intermediate_failed = False`).
  - CDC đọc từ slot `logix_m1_slot` bắt đủ 1 sự kiện xóa (`op="d"`, `lsn=14`), 1 bản ghi tombstone (`value=None`) cho `LX-DEL-001`, và đủ 4 trạng thái của `LX-HOP-001`: `CREATED → IN_TRANSIT → DELIVERY_FAILED → COD_COLLECTED`.

### M2 — Transactional Outbox
- Lệnh chạy: `.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/autograder -k m2 -q` (3/3 passed).
- Kết quả:
  - Khi không lỗi, `write_order_and_outbox_atomic` commit thành công cả 2 bảng `cod_shipments` và `outbox_events` (mỗi bảng 1 dòng).
  - Khi tiêm lỗi (`fail_after_order=True`), transaction rollback sạch, cả 2 bảng đều 0 dòng.
  - `route_outbox_event` gửi đúng vào topic `logix.outbox.event.Shipment`, key `LX-KEY-99` (nên 3 sự kiện vào chung 1 partition, giữ đúng thứ tự) và đủ headers `event_id`, `event_type`.

### M3 — Crash-and-Replay Proof
- Lệnh chạy: `.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/autograder -k m3 -q` và `lab/tests/test_edge_cases.py` (pass hết).
- Kết quả 4 lượt đối chứng (`crash_after_n=4`):

| Lượt chạy | Sink | Crash/Replay | Số dòng | Tổng COD (VND) | SHA-256 |
|---|---|---|---:|---:|---|
| 1. Golden | Merge | Không | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| 2. Merge Replay | Merge | Có (sau 4 tin) | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| 3. Append Baseline | Append | Không | 12 | 7.850.000 | `36500a95a427a657bf933683aac3d732066c0058c726718eccfc95d3eb9b17a9` |
| 4. Append Replay | Append | Có (sau 4 tin) | 16 | 10.900.000 | `dee53df504e0ee3aac0a9cf1693b59cbd8e6546148a0b3c4fa2dfb324e94b65b` |

- Giải thích:
  - Merge sink sau khi crash và replay vẫn khớp 100% bản Golden (5 dòng, 2.650.000 đồng, trùng SHA-256) vì upsert theo khóa chính `shipment_id` kết hợp kiểm tra LSN không bị ghi đè dữ liệu cũ.
  - Append sink khi **không crash** đã có 12 dòng (7.850.000 đồng) do ghi thêm mọi lần update và không xóa được `LX-2003`. Khi **crash sau 4 tin và replay**, số dòng tăng thêm đúng 4 dòng thành 16 dòng (`replay_extra_rows = 4`), tổng tiền bị đội lên 10.900.000 đồng.

### M4 — Replication Slot Hygiene
- Lệnh chạy: `.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/autograder -k m4 -q` (1/1 passed).
- Kết quả:
  - Khi pause connector và ghi 12 sự kiện nhiễu, lag tăng lên `50.918` byte (> 32.768 byte → `alert_triggered = True`).
  - Bật lại connector và chạy heartbeat thì `lag_after_heartbeat_bytes = 0`.
  - Drop slot và gọi `reclaim_wal()` thì `retained_wal_after_drop_bytes = 0`.

### M5 — Schema Evolution BACKWARD
- Lệnh chạy: `.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/autograder -k m5 -q` (2/2 passed).
- Kết quả:
  - `v1` và `v2` (thêm `cod_fee_vnd` có `default: 0`) được chấp nhận, tăng lên version 1 và 2.
  - `v3` bị từ chối vì thêm trường bắt buộc `customs_clearance_code` không có `default`.
  - `v4` bị từ chối vì đổi kiểu `cod_amount_vnd` từ `int` sang `string`.

### Tham khảo Docker/dbt
Không làm phần tham khảo (tùy chọn, không cộng điểm).

## 4. Quyết định kỹ thuật

- Mình chọn xử lý consumer theo thứ tự **ghi sink trước, commit offset sau (at-least-once)** và dùng **Merge sink** để đảm bảo idempotent.
- Nếu commit offset trước khi ghi sink, khi crash sẽ mất dữ liệu; còn ghi sink trước sẽ bị xử lý lặp khi replay nên cần Merge sink + LSN guard để không bị nhân đôi dòng.
- Trên production thật, việc quản lý offset và merge do Kafka Connect / warehouse đảm nhiệm ở quy mô phân tán, còn trong bài lab chỉ chạy tuần tự trên SQLite in-memory.

## 5. Khó khăn và cách xử lý

- Máy chưa cài sẵn `pytest` ở Python gốc → tạo `.venv` và cài `pytest==8.4.2` từ `lab/config/requirements.txt`.
- Khi chạy `test_frozen.py` bị lỗi quyền thư mục `Temp` mặc định của Windows (`PermissionError`) → đặt lại biến môi trường `TEMP`/`TMP` sang thư mục có quyền ghi rồi chạy lại thì pass 18/18.

## 6. Tự đánh giá và sử dụng AI

- Tự đánh giá theo `docs/RUBRIC.md`: Hoàn thành đủ 5 milestone M1–M5 (100/100), đạt `FROZEN OK` và đủ 2 tiêu chí của M3.
- Sử dụng AI: Dùng AI để xem nhanh yêu cầu đề, gợi ý code cho 7 hàm TODO trong `lab/src/template.py` và chỉnh gọn báo cáo. Mình đã tự kiểm tra lại bằng cách chạy thật toàn bộ test (`check_frozen.py`, `pytest-core`, `pytest-edge`) và đối chiếu số liệu thực tế.

## 7. Tài liệu tham khảo

- Các file hướng dẫn trong repo (`README.md`, `docs/exercises.md`, `docs/student_guide.md`, `docs/RUBRIC.md`, `docs/RULES.md`, `docs/SUBMISSION.md`).
