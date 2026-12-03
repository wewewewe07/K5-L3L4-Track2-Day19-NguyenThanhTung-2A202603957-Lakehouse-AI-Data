# Báo cáo cá nhân — Lab 19

## 1. Thông tin

- **Họ và tên:** Nguyễn Thanh Tùng
- **MSSV:** 2A202603957
- **Lớp:** L3B (K5 · L3/L4 · Track 2 · Day 19)
- **Repo bài nộp:** https://github.com/wewewewe07/K5-L3L4-Track2-Day19-NguyenThanhTung-2A202603957-Lakehouse-AI-Data
- **Commit được nộp:** `81d7ee6`
- **Python, hệ điều hành và phiên bản dependency thực tế:** Python 3.13.7, Windows 11, `numpy` 2.0.2, `pytest` 8.4.2

## 2. Tóm tắt cách làm

Trong Lab 19, em đã hoàn thành đầy đủ 5 checkpoint chính (`CP1`–`CP5`) và phần mở rộng `Stretch S1` trong tệp `../../lab/src/template.py` nhằm mô phỏng vòng đời quản trị dữ liệu AI trên kiến trúc Lakehouse:

- **Ghim phiên bản dữ liệu và Time Travel (M1):** Đóng gói thông tin định danh chạy thực nghiệm (`table`, `snapshot_id`, `model_id`, `dimension`, `prompt_version`, `index_version`) vào tệp `run_manifest.json` để đảm bảo khả năng tái lập. Khi truy vấn lịch sử qua `snapshot_id` cũ, engine đọc đúng trạng thái dữ liệu tại thời điểm đó mà không làm thay đổi hay lùi con trỏ `current_snapshot_id` hiện hành.
- **Tách biệt luồng đọc trực tiếp và ghi qua Catalog (M2):** Sử dụng `DirectPathTableReader` để đọc trực tiếp metadata và data file ở chế độ chỉ đọc (`read-only`), chặn mọi thao tác ghi trực tiếp. Mọi thao tác cập nhật đều đi qua `LocalIcebergCatalog` với cơ chế kiểm tra nguyên tử (CAS + `os.replace`) giúp tiến tiến `snapshot_id` an toàn.
- **Chu trình xóa dữ liệu 3 pha (M3):** Kiểm chứng cơ chế *Delete-But-Still-There* của Iceberg: `logical_delete` chỉ tạo snapshot mới loại bỏ bản ghi khỏi góc nhìn hiện tại; `expire_snapshots` cắt liên kết tra cứu snapshot cũ qua Catalog nhưng chưa xóa vật lý; chỉ khi gọi `remove_orphan_files` thì các tệp dữ liệu không còn snapshot nào tham chiếu mới bị dọn dẹp khỏi đĩa.
- **Tái nhúng tăng trưởng theo khóa nội dung (M4):** Áp dụng khóa tổng hợp `(chunk_hash, model_id, dimension)` để nhận diện các đoạn văn bản không đổi, bỏ qua bước gọi embedder dư thừa, đồng thời giữ lại song song các vector ở chiều cũ (64d) khi bổ sung chiều mới (128d).
- **Cắt tỉa phân vùng và nâng cấp định dạng bảng (M5 & Stretch S1):** Phân chia dữ liệu theo chiến lược phân vùng ẩn `bucket(4, depot_id)` kết hợp `truncate(2, region)` để bỏ qua các tệp không khớp điều kiện lọc; đồng thời thử nghiệm nâng cấp bảng từ `format-version = 2` lên `3` để gắn `_row_id` và xuất tệp sidecar deletion vector.

**Giới hạn của engine mô phỏng:**
- Hệ thống lưu metadata/manifest dưới dạng tệp JSON và data file dưới dạng JSONL cục bộ thay vì định dạng nhị phân Parquet và Avro như Apache Iceberg thực tế.
- Cơ chế kiểm soát đồng thời sử dụng file lock cục bộ kết hợp `os.replace` trên một máy đơn lẻ, chưa mô phỏng dịch vụ REST Catalog phân tán hay xung đột đa tiến trình qua mạng.
- Hàm chuyển đổi phân vùng `bucket_transform` sử dụng hàm băm MD5 thay vì thuật toán Murmur3 chuẩn của Iceberg; tệp deletion vector (`puffin/dv-*.json`) lưu dạng JSON mô phỏng thay vì tệp nhị phân Puffin chứa Roaring Bitmap.
- Lớp `DeterministicMrlEmbedder` tạo vector xác định từ mã băm của token nhằm phục vụ việc đếm chính xác số lần gọi (`call_count`) và kiểm thử đơn vị, không chạy suy luận trên mô hình ngôn ngữ `Qwen3` thật.

## 3. Kết quả và bằng chứng

- **Mã nguồn bài làm:** `../../lab/src/template.py` (commit `928a42e`)
- **Các tệp log bằng chứng trong `../../lab/results/`:**
  - Bộ kiểm thử lõi (Core): `../../lab/results/pytest-core.txt` (`8 passed, 2 deselected`)
  - Bộ kiểm thử biên & tệp khóa (Edge & FROZEN): `../../lab/results/pytest-edge.txt` (`20 passed`)
  - Bộ kiểm thử mở rộng (Stretch S1): `../../lab/results/pytest-stretch.txt` (`2 passed, 8 deselected`)
  - Tệp manifest thực nghiệm: `../../lab/results/run_manifest.json`

### M1 — Time Travel và Run Manifest

- **Lệnh kiểm tra:** `python lab/tools/test_lab.py lab/tests/autograder -k m1 -q`
- **Commit / Log:** `928a42e` | `../../lab/results/pytest-core.txt`, `../../lab/results/run_manifest.json`
- **Hành vi quan sát và giải thích:** Khi nạp 8 chunk dữ liệu phiên bản `v1`, bảng tạo `snap_v1 = 1001` và ghi thông tin ghim vào `../../lab/results/run_manifest.json` cùng cấu hình `model_id = "Qwen3-Embedding-0.6B-LocalZeroKey"`, `dimension = 64`, `prompt_version = "ops-assistant-v2.3"`, `index_version = "cosine-mrl64-v1"`. Sau khi cập nhật bảng sang `v2` bằng `replace_rows_by_key`, bảng tiến lên `snap_v2 = 1002`. Khi thực hiện truy vấn Time Travel tại `snapshot_id = 1001`, hệ thống đọc được đầy đủ 8 `chunk_hash` lịch sử và lấy ra mức phí `1.5%` tại `CHUNK-COD-01A`, trong khi truy vấn tại bản mới nhất trả về `2.0%`. Sau thao tác đọc lịch sử, `current_snapshot_id` của bảng vẫn giữ nguyên ở `1002` (`read_did_not_rollback = True`).

### M2 — Direct Path và Catalog

- **Lệnh kiểm tra:** `python lab/tools/test_lab.py lab/tests/autograder -k m2 -q`
- **Commit / Log:** `928a42e` | `../../lab/results/pytest-core.txt`
- **Hành vi quan sát và giải thích:** Khi khởi tạo `DirectPathTableReader` trỏ trực tiếp tới tệp metadata tại `snap_before = 1001`, luồng đọc trả về đầy đủ 8 dòng dữ liệu, nhưng mọi nỗ lực gọi `write_rows` trực tiếp trên đường dẫn này đều bị từ chối với ngoại lệ `PermissionError` (`direct_write_blocked = True`). Ngược lại, khi thực hiện ghi thêm `CHUNK-EXTREA-09` thông qua `LocalIcebergCatalog`, giao dịch ghi thành công, snapshot hiện hành tiến lên `snap_after = 1002` (`catalog_snapshot_advanced = True`) và tổng số dòng đọc lại tăng lên 9 dòng.

### M3 — Delete-But-Still-There

- **Lệnh kiểm tra:** `python lab/tools/test_lab.py lab/tests/autograder -k m3 -q`
- **Commit / Log:** `928a42e` | `../../lab/results/pytest-core.txt`
- **Hành vi quan sát và giải thích:** Sau khi nạp 8 chunk `v1` (`1001`), em nạp riêng bản ghi cần thu hồi `CHUNK-RECALL-01` để tạo `snap_before_delete = 1002` gắn với một tệp `.jsonl` độc lập.
  1. **Sau `logical_delete` (tạo snapshot `1003`):** Truy vấn tại snapshot mới nhất không còn thấy `CHUNK-RECALL-01` (`present_in_latest = False`), nhưng đọc Time Travel ở snapshot `1002` vẫn truy xuất được bản ghi này (`True`) và tệp `.jsonl` vật lý trên đĩa vẫn nguyên vẹn (`True`).
  2. **Sau `expire_snapshots(keep_last=1)`:** Snapshot `1002` bị loại khỏi danh sách snapshot hợp lệ nên việc đọc lại `1002` qua Catalog ném lỗi `KeyError` (`prior_snapshot_readable_after_expire = False`), tuy nhiên tệp `.jsonl` vật lý vẫn còn nằm trong thư mục dữ liệu (`True`).
  3. **Sau `remove_orphan_files()`:** Bộ dọn dẹp quét các tệp không còn nằm trong manifest của bất kỳ snapshot sống nào và xóa bỏ tệp chứa `CHUNK-RECALL-01` khỏi thư mục `data/` (`physical_file_exists_after_orphan_cleanup = False`).

### M4 — Hash-Keyed Incremental Re-Embed

- **Lệnh kiểm tra:** `python lab/tools/test_lab.py lab/tests/autograder -k m4 -q`
- **Commit / Log:** `928a42e` | `../../lab/results/pytest-core.txt`
- **Hành vi quan sát và giải thích:** Quá trình chạy qua 3 lượt cập nhật ghi nhận số lần gọi embedder lần lượt là `8`, `2` và `8`:
  - **Lượt 1 (`v1`, `64d`):** Chưa có cache, hệ thống gọi embedder `8` lần cho cả 8 chunk (tạo 8 hàng vector).
  - **Lượt 2 (`v2`, `64d`):** Có 6/8 chunk giữ nguyên `chunk_hash` nên được tái sử dụng trực tiếp; embedder chỉ bị gọi `2` lần cho `CHUNK-COD-01A` và `CHUNK-COD-01B` vừa thay đổi nội dung (nâng tổng số lên 10 hàng vector).
  - **Lượt 3 (nâng chiều lên `128d`):** Do thành phần `dimension` trong khóa thay đổi từ `64` sang `128`, embedder được gọi `8` lần cho không gian chiều mới trong khi toàn bộ 10 hàng vector `64d` trước đó vẫn được giữ lại. Bảng vector kết quả có tổng cộng `18` hàng, lưu trữ đồng thời cả hai chiều `64d` và `128d`.

### M5 — Partition Pruning

- **Lệnh kiểm tra:** `python lab/tools/test_lab.py lab/tests/autograder -k m5 -q`
- **Commit / Log:** `928a42e` | `../../lab/results/pytest-core.txt`
- **Hành vi quan sát và giải thích:** Dữ liệu 8 chunk được tách ghi vào 4 data file tương ứng với 4 bưu cục khác nhau (`total_files = 4`). Khi thực thi truy vấn với bộ lọc `region_prefix = 'HN'` và `depot_id = 'HN-CG'` (tương ứng giá trị băm `bucket = 1`), bộ lập kế hoạch cắt tỉa được 3 tệp (`files_pruned = 3`): hai tệp của bưu cục `SG-Q1` và `DN-HC` bị loại do sai khác cả tiền tố vùng (`SG`, `DN`) lẫn giá trị bucket; tệp của bưu cục `HN-DD` tuy trùng tiền tố vùng `HN` nhưng có giá trị băm `bucket = 0` khác `bucket = 1` nên cũng bị loại bỏ. Hệ thống chỉ mở và quét đúng 1 tệp (`files_scanned = 1`), trả về chính xác 2 bản ghi `["CHUNK-COD-01A", "CHUNK-COD-01B"]`.

### Stretch S1: v2→v3 (tùy chọn, +5)

- **Lệnh kiểm tra:** `python lab/tools/test_lab.py lab/tests/autograder -m stretch -q`
- **Commit / Log:** `928a42e` | `../../lab/results/pytest-stretch.txt`
- **Hành vi quan sát và giải thích:** Em đã hoàn thành phần mở rộng Stretch S1 (`+5` điểm ghi riêng ngoài 100 điểm core). Bảng được khởi tạo ở `format-version = 2` và nạp 8 dòng dữ liệu (`snap_v2`), sau đó nâng cấp lên `format-version = 3` qua `upgrade_to_v3()` và thực hiện xóa logic bản ghi `CHUNK-SLA-04B` (`snap_v3`). Kết quả kiểm tra xác nhận đọc tại `snap_v2` thu được `8` dòng, đọc tại `snap_v3` thu được `7` dòng; toàn bộ các dòng đều được gắn định danh dòng `_row_id` (`row_ids_present = True`), đồng thời engine sinh tệp sidecar `puffin/dv-*.json` lưu danh sách `deleted_row_ids` (`puffin_dv_created = True`).

## 4. Quyết định kỹ thuật

Em lựa chọn phân tích quyết định thiết kế ở **M4 (Khóa tổng hợp `(chunk_hash, model_id, dimension)` và bảo toàn vector cũ khi nâng chiều)**:

- **Đầu vào / Đầu ra:** Hàm nhận đầu vào là danh sách các chunk của phiên bản tài liệu mới, thông số mô hình/chiều đích (`model_id`, `dimension`) cùng danh sách `existing_embeddings` hiện có. Thay vì ghi đè toàn bộ bảng vector, hàm sao chép nguyên vẹn `existing_embeddings` làm nền, kiểm tra sự tồn tại của bộ khóa `(chunk_hash, model_id, dimension)`, và chỉ nối thêm (append) các bản ghi mới cho những tổ hợp chưa từng xuất hiện. Kết quả đầu ra là một bảng gồm 18 hàng vector (10 hàng `64d` từ hai phiên bản `v1`, `v2` và 8 hàng `128d` mới) thay vì xóa đi chỉ còn 8 hàng.
- **Đánh đổi (Trade-off):** Cách làm này chấp nhận tiêu tốn thêm dung lượng lưu trữ tạm thời do giữ lại các vector của chiều cũ (`64d`) và các phiên bản nội dung cũ. Đổi lại, hệ thống tiết kiệm được 75% chi phí tính toán khi cập nhật tài liệu cục bộ (chỉ gọi embedder 2 lần thay vì 8 lần ở lượt `v2`), đồng thời hỗ trợ chuyển đổi chỉ mục truy hồi từ `64d` sang `128d` không gián đoạn (*zero-downtime blue/green cutover*): dịch vụ tìm kiếm vẫn có thể phục vụ trên index `64d` trong lúc dựng index `128d` và quay lui ngay lập tức nếu chất lượng truy hồi ở chiều mới gặp sự cố.
- **Khác biệt giữa Production và phần mô phỏng trong Lab:** Trong môi trường production, vector thường được lưu dưới dạng cột mảng số thực cố định (fixed-size float array) trong định dạng Parquet, Lance hoặc Vector Database chuyên dụng đi kèm mô hình nhúng thật (như `Qwen3-Embedding` hỗ trợ Matryoshka Representation Learning), và có tác vụ thu gom rác định kỳ để xóa các chiều cũ sau khi toàn bộ lưu lượng truy vấn đã chuyển sang index mới. Trong bài lab, dữ liệu được mô phỏng bằng danh sách từ điển (list of dicts) trong bộ nhớ và dùng hàm băm xác định thay cho suy luận mạng nơ-ron.

## 5. Khó khăn và cách xử lý

Trong quá trình triển khai và kiểm thử, em đã gặp và tự xử lý 3 lỗi thực tế sau:

1. **Đổi nhầm tên tham số hàm `build_run_manifest` (M1):**
   - *Hiện tượng & Tái hiện:* Khi chuẩn hóa cấu trúc JSON đầu ra để đổi key thành `"table"`, em sửa nhầm cả tên tham số đầu vào của hàm từ `table_name: str` thành `table: str`. Khi chạy `pytest`, bài test `test_m1_run_manifest_pins_snapshot_model_prompt_and_index` báo lỗi `TypeError: build_run_manifest() got an unexpected keyword argument 'table_name'`.
   - *Cách xử lý & Kiểm tra lại:* Khôi phục đúng chữ ký hàm `table_name: str` theo giao diện chuẩn của template và chỉ ánh xạ key `"table": str(table_name)` bên trong dictionary trả về. Chạy lại `python lab/tools/test_lab.py lab/tests/autograder -k m1 -q` đã vượt qua toàn bộ kiểm thử.
2. **Truy cập sai kiểu trả về của `explain_pruning` và lỗi chính tả tham số `format_version` (M5):**
   - *Hiện tượng & Tái hiện:* Ban đầu em gọi `plan.total_files` như thuộc tính của một đối tượng khiến chương trình ném lỗi `AttributeError: 'dict' object has no attribute 'total_files'`, đồng thời gõ nhầm tham số khởi tạo bảng thành `format_verison=2`.
   - *Cách xử lý & Kiểm tra lại:* Đọc lại mã nguồn cài đặt trong `lab/src/lakehouse_engine.py` để xác nhận kiểu dữ liệu trả về, sửa cú pháp truy cập từ khóa từ điển thành `plan["total_files"]` và sửa đúng tên tham số `format_version=2`. Kiểm tra lại bằng lệnh test M5 cho kết quả cắt tỉa chính xác.
3. **Gộp nhầm commit tệp thu hồi và giải nén sai kiểu trả về của `logical_delete` (M3 & Stretch S1):**
   - *Hiện tượng & Tái hiện:* Ở M3, ban đầu em gán biến `recall_file` ngay tại lệnh `append_rows(v1_rows)` thay vì tách riêng thao tác nạp `CHUNK-RECALL-01`, làm tệp vật lý chứa chung các bản ghi đang hoạt động nên không thể kiểm chứng việc xóa tệp mồ côi. Ở Stretch S1, việc gọi `append_rows` hai lần làm bảng có tới 16 dòng, đồng thời câu lệnh `snap_v3, _ = table.logical_delete(...)` gây lỗi `TypeError: cannot unpack non-iterable int object` vì phương thức này chỉ trả về một số nguyên `snapshot_id`.
   - *Cách xử lý & Kiểm tra lại:* Tách riêng bước nạp `CHUNK-RECALL-01` thành một commit độc lập để sinh data file riêng trong M3; loại bỏ lệnh nạp trùng và sửa lại cách nhận giá trị trả về `snap_v3 = table.logical_delete(...)` trong S1. Chạy lại `python lab/tools/test_lab.py lab/tests/autograder -m stretch -q` đạt `2 passed`.

## 6. Tự đánh giá và sử dụng AI

### Tự đánh giá đối chiếu `docs/RUBRIC.md`

| Hạng mục | Điểm tối đa | Tự đánh giá | Trạng thái |
| :--- | :---: | :---: | :--- |
| **CP1 / M1:** Time Travel & Run Manifest | 25 | 25/25 | Đạt đủ tiêu chí |
| **CP2 / M2:** Direct Path & Catalog | 10 | 10/10 | Đạt đủ tiêu chí |
| **CP3 / M3:** Delete-But-Still-There | 25 | 25/25 | Đạt đủ tiêu chí |
| **CP4 / M4:** Hash-Keyed Incremental Re-Embed | 25 | 25/25 | Đạt đủ tiêu chí |
| **CP5 / M5:** Partition Pruning | 15 | 15/15 | Đạt đủ tiêu chí |
| **Tổng điểm Core** | **100** | **100/100** | **Hoàn thành (không có mục chưa đạt)** |
| **Stretch S1:** Nâng cấp bảng `v2 → v3` & Deletion Vector | +5 | +5/5 | Hoàn thành phần mở rộng |

### Khai báo sử dụng AI

- **Công cụ sử dụng:** Trợ lý AI tích hợp trong IDE (Antigravity / Gemini).
- **Mục đích sử dụng:** Hỗ trợ tóm tắt cấu trúc thư mục và giao diện lập trình (API) của `lab/src/lakehouse_engine.py`, giải thích cơ chế gom nhóm phân vùng ẩn ở M5, giải thích nguyên lý khóa tổng hợp `(chunk_hash, model_id, dimension)` ở M4 và hỗ trợ rà soát nguyên nhân các lỗi cú pháp (`TypeError`, `AttributeError`).
- **Tự kiểm chứng:** Em trực tiếp viết và chỉnh sửa toàn bộ mã nguồn trong `lab/src/template.py`; tự thực thi công cụ kiểm tra tính toàn vẹn tệp khóa `python lab/tools/check_frozen.py` (đạt `17/17 files OK`); tự chạy toàn bộ các bộ kiểm thử (`autograder`, `test_edge_cases.py`, `test_frozen.py`), đối chiếu trực tiếp nội dung tệp kết quả `../../lab/results/run_manifest.json` và tự biên soạn báo cáo này từ số liệu chạy thực tế.

## 7. Tài liệu tham khảo

- Tài liệu hướng dẫn và quy chuẩn trong repository bài tập: `README.md`, `docs/student_guide.md`, `docs/CHECKPOINTS.md`, `docs/RUBRIC.md`, `docs/references/README.md`, `docs/references/duckdb/iceberg_duckdb_reference.sql`.
- Mã nguồn mô phỏng được cung cấp trong bài lab: `lab/src/lakehouse_engine.py`.
- Đặc tả kỹ thuật Apache Iceberg Table Spec (v2/v3) và Apache Iceberg Puffin Spec: https://iceberg.apache.org/spec/ và https://iceberg.apache.org/puffin-spec/.