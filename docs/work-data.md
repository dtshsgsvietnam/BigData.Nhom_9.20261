# Giao việc cho agent DATA

**Mục tiêu.** Đưa dump Wikimedia qua downloader, raw snapshot, curated Parquet và batch analytics. Bàn giao output batch để PLATFORM nạp vào ClickHouse và STREAM dùng làm chuẩn đối chiếu. DATA sở hữu logic phân tích và biên tập báo cáo cuối.

**Mốc bắt đầu.** GitHub ngày 02/12/2026 có **17 issue DATA đang mở** gồm 15 core và 2 stretch. PB-004, PB-101 và PB-007 đã Closed. Dùng code nền tại commit `545f7bf` trên `feature/pb004-pb006-pb007-pb101-pb105-data-foundation`, hoặc nhánh mới hơn đã chứa commit đó. Làm trên nhánh riêng, ví dụ `codex/data-batch-analytics`. Khi khởi động hãy đối chiếu issue/PR mới hơn để tránh làm lại phần đã có. Nguồn trạng thái là [GitHub Issues](https://github.com/dtshsgsvietnam/BigData.Nhom_9.20261/issues).

## Prompt dùng ngay

**Prompt 1 — đưa batch chạy và bàn giao dữ liệu.**

> Đọc `docs/work-data.md`, repo hiện tại và các issue/PR mới hơn. Bạn sở hữu DATA. Triển khai đợt 1 theo thứ tự phụ thuộc, bắt đầu PB-102, PB-103 và PB-108. Khi có storage và Spark, tiếp tục PB-106, PB-206, PB-209 và PB-301 trên một snapshot mẫu có manifest. Bàn giao parser, manifest và output batch cho PLATFORM/STREAM theo mục bàn giao. Tự chạy kiểm thử, ghi lệnh và evidence theo PB-ID. Nếu hạ tầng còn thiếu, làm phần offline, chuẩn bị lệnh tích hợp và ghi chính xác điều kiện chờ. Đi tiếp mọi issue đã đủ điều kiện. Cuối lượt báo issue, artifact và bước còn thiếu để nghiệm thu.

**Prompt 2 — phân tích, benchmark và báo cáo.**

> Tiếp tục trên nhánh DATA từ kết quả đợt 1 trong `docs/work-data.md`. Kiểm tra artifact và các phụ thuộc đã bàn giao rồi triển khai đợt 2: hai layout, batch analytics, attention, snapshot benchmark, benchmark layout và báo cáo. Chạy các phần đã đủ điều kiện và để chỗ trống có ghi nguồn cần bổ sung cho số đo còn chờ. Stretch chỉ làm sau core. Giữ cùng schema/version và input giữa các phép so. Bàn giao mọi evidence và ghi rõ các review còn chờ.

Nếu dùng một prompt, nối hai prompt và yêu cầu agent đi hết các việc đã đủ điều kiện qua cả hai đợt.

## Cơ sở đã có

- [Scope v1](data-scope.md) dùng UTC, lịch sử 168 giờ và phân tích 168 giờ. 336 file là mục tiêu của phạm vi này. Bắt đầu bằng mẫu nhỏ có manifest rồi mở rộng theo PB-108. Tên file dump là **cuối** giờ, ví dụ `...-000000.gz` thuộc giờ 23:00 của ngày trước.
- [Contract v1](data-contract.md), [parser tham chiếu](../processing/contracts.py) và [JSON Schema](../config/schemas/pageviews-v1.schema.json) đã có. Dùng lại quy tắc identity từ filename/hash/số dòng vật lý và giữ title token. Whitelist gồm `en`, `en.m`, `vi`, `vi.m`. Giữ `raw_project` và `access`. Log rejected và excluded riêng.
- [Fixture synthetic](../tests/fixtures/pageviews-v1/manifest.json) có 14 valid, 9 rejected, 4 excluded, SUM(views)=73. [Excerpt thật](../tests/fixtures/wikimedia-observed/provenance.json) có 12 dòng, SUM(views)=13. Gzip đầy đủ từng được khảo sát và nằm trong `data/` trên máy cũ. Agent ở checkout khác có thể tải lại bằng lệnh trong [khảo sát PB-101](dump-survey.md).
- Proof PB-005 chạy Python/SQLite và benchmark PB-006 chạy SQLite local. Lưu riêng bằng chứng Spark/MinIO thật. [Proof hiện có](../reports/pb007/proof.json).

## Đợt 1 — ingestion và batch có thể tích hợp

| Issue | Phụ thuộc trong issue | Việc làm và bằng chứng nghiệm thu |
|---|---|---|
| [PB-102 · #91](https://github.com/dtshsgsvietnam/BigData.Nhom_9.20261/issues/91) | PB-101, PB-105 | CLI tải theo UTC range, map đúng file cuối giờ và tháng, retry có giới hạn, tiếp tục file dở khi nguồn/range khớp, verify gzip/checksum trước publish file local. Chạy mẫu, chạy lại cùng range để chứng minh không nhân đôi, ghi rõ giờ thiếu và lỗi nguồn. |
| [PB-103 · #92](https://github.com/dtshsgsvietnam/BigData.Nhom_9.20261/issues/92) | PB-007, PB-101 | Đóng gói đường dùng parser chung cho batch/STREAM dựa trên `processing/contracts.py`. Kiểm tra fixture thật và synthetic, các lỗi UTF-8/số/time/title/project, và provenance trước/sau filter. Xử lý input theo file/partition để job lớn có đường chạy phù hợp. Bàn giao import/CLI, schema và fixture expected sớm. |
| [PB-108 · #96](https://github.com/dtshsgsvietnam/BigData.Nhom_9.20261/issues/96) | PB-101 | Đo bytes nén, record counts, output curated bytes và thời gian tạo sample. Tách số đo và dự phóng storage/time/cost cho các mức dữ liệu. Đo raw ngay, chốt dự phóng sau khi có curated sample PB-206. Ghi mục chưa đo và cùng PLATFORM chọn phạm vi khả thi. |
| [PB-106 · #95](https://github.com/dtshsgsvietnam/BigData.Nhom_9.20261/issues/95) | PB-102, **PLATFORM PB-202** | Tạo manifest ID, source URL, SHA-256, size, UTC window, status và coverage. Publish raw đúng prefix bằng create-only, commit manifest cuối, kiểm tra gián đoạn/tải lại và cùng PLATFORM bàn giao quyền publisher. Bàn giao cùng manifest URI cho batch và STREAM. |
| [PB-206 · #100](https://github.com/dtshsgsvietnam/BigData.Nhom_9.20261/issues/100) | PB-103, PB-106, **PLATFORM PB-203** | Spark đọc snapshot theo manifest, dùng quy tắc parse chung, ghi curated Parquet theo snapshot/run/layer đúng layout. Kiểm schema, count/SUM và source keys bằng fixture, thử rerun. Lưu input manifest, app ID, config và output manifest/completion marker. |
| [PB-209 · #102](https://github.com/dtshsgsvietnam/BigData.Nhom_9.20261/issues/102) | PB-206 | Report selected/rejected/excluded, missing UTC hours, unique/duplicate keys, count/SUM theo project/access. Có case một giờ đủ với zero views và một giờ thiếu dữ liệu. Đưa coverage marker cho attention và tiêu chí chọn benchmark snapshot. |
| [PB-301 · #104](https://github.com/dtshsgsvietnam/BigData.Nhom_9.20261/issues/104) | PB-206 | Tạo hourly/daily views, project traffic và topN ổn định với tie-break được công bố. So exact keys/bounds/SUM/topN với expected. Bàn giao output grain, keys, UTC window bounds, metric/schema version, URI, marker, sample rows và lệnh chạy. Đây là đầu vào của PB-603/609 và PB-506/507. |

Ưu tiên có một đường từ raw manifest đến curated và aggregate trước khi mở rộng dung lượng. Trong lúc chờ PB-202/PB-203, có thể xây manifest và chạy parser/aggregate trên fixture, chuẩn bị command cho môi trường thật.

## Đợt 2 — analytics, benchmark và bàn giao cuối

| Issue | Phụ thuộc trong issue | Việc làm và bằng chứng nghiệm thu |
|---|---|---|
| [PB-207 · #101](https://github.com/dtshsgsvietnam/BigData.Nhom_9.20261/issues/101) | PB-206, PB-006 | Tạo tối thiểu hai layout Parquet cho cùng snapshot, ví dụ ngày so với ngày/giờ nếu workload phù hợp. Giữ nội dung và compression, cung cấp scripts, file count/size và kiểm equivalence trước khi đo. |
| [PB-304 · #105](https://github.com/dtshsgsvietnam/BigData.Nhom_9.20261/issues/105) | PB-301 | Query và diễn giải long-tail, profile ngày/tuần và khác biệt en/vi theo coverage. Có denominators và history phù hợp. Chỉ liên kết page khác ngôn ngữ khi có khóa đối chiếu đáng tin. Bàn giao view/query cho PB-605. |
| [PB-401 · #106](https://github.com/dtshsgsvietnam/BigData.Nhom_9.20261/issues/106) | PB-301, PB-004 | Tách rolling history `[t-168h,t)`; công bố minimum history, cold-start, coverage, missing/zero và zero variance. Dùng fixture kiểm future leakage, missing và std=0. |
| [PB-402 · #107](https://github.com/dtshsgsvietnam/BigData.Nhom_9.20261/issues/107) | PB-401 | Định nghĩa score, epsilon, minimum views, threshold và `metric_version`. Có query rapid growth, fixture tính tay và ví dụ giải thích. Công bố version/grain của output cho serving. |
| [PB-405 · #108](https://github.com/dtshsgsvietnam/BigData.Nhom_9.20261/issues/108) | PB-402 | Định nghĩa short-lived/sustained/recurring, duration, gap và biên phạm vi. Chọn case thật khi đủ coverage, hiển thị views/baseline/score, giải thích nhãn theo quy tắc. Bàn giao case cùng time series và provenance cho PB-605 và demo. |
| [PB-109 · #103](https://github.com/dtshsgsvietnam/BigData.Nhom_9.20261/issues/103) | PB-108, PB-206, PB-209 | Chọn dataset benchmark theo sức chứa và workload. Đóng băng snapshot ID, raw/curated manifests, hashes, range, coverage, count/size và lý do vừa đủ. PLATFORM và STREAM nhận đúng snapshot này trước các lần đo chính thức. |
| [PB-702 · #121](https://github.com/dtshsgsvietnam/BigData.Nhom_9.20261/issues/121) | PB-109, PB-207, PB-006 | Đo hai layout A/B với cùng workload, dataset và config theo protocol. Có repeats, runtime/scan/file stats, diễn giải pruning/over-partitioning. Nộp run manifests và số liệu cho PB-903. |
| [PB-904 · #131](https://github.com/dtshsgsvietnam/BigData.Nhom_9.20261/issues/131) | PB-405, **STREAM PB-507**, **PLATFORM PB-903** | Soạn sớm scope, data, analytics và cấu trúc báo cáo. Ba role viết phần sở hữu, DATA biên tập. Chốt báo cáo sau khi có đối chiếu batch-stream và chỉ mục thí nghiệm, kiểm các số liệu/giới hạn và review cả nhóm. |
| [PB-S01 · #135](https://github.com/dtshsgsvietnam/BigData.Nhom_9.20261/issues/135) | Stretch, sau core | Recent Changes với source lineage/schema riêng và chứng minh thêm giá trị phân tích. |
| [PB-S02 · #136](https://github.com/dtshsgsvietnam/BigData.Nhom_9.20261/issues/136) | Stretch, sau core | Multilingual correlation với cách liên kết chủ đề đáng tin, chuẩn hóa và kiểm tra độ phủ. |

## Ranh giới với STREAM và điểm cần chờ

**DATA có thể làm đường batch và attention song song với STREAM.** Phụ thuộc runtime trực tiếp ở đợt 1 đến từ PLATFORM PB-202/PB-203. Phụ thuộc STREAM trực tiếp của DATA là PB-507 để chốt PB-904. PB-904 còn chờ PB-903, mà PB-903 cần kết quả replay-rate và recovery của STREAM.

| Bên giao phụ trách | Bên nhận và nội dung giao |
|---|---|
| DATA PB-103/PB-106 | STREAM PB-502/PB-504 lấy parser chung, schema, fixture, URI manifest và checksum. STREAM phụ trách Kafka producer/consumer, replay rate và lỗi envelope. |
| DATA PB-301 | STREAM PB-506/PB-507 lấy batch output chuẩn, keys, bounds, SUM và topN. STREAM phụ trách watermark, finalized windows, checkpoint và việc đối chiếu trên runtime thật. |
| DATA PB-301/PB-304/PB-405 | PLATFORM PB-603/PB-605 lấy output batch, queries, version và case burst. PLATFORM phụ trách DDL, load retry và dashboard. |
| DATA PB-109/PB-702 | PLATFORM và STREAM lấy frozen snapshot. PLATFORM PB-903 nhận kết quả đo layout. STREAM tự đo replay/fault với cùng snapshot. |

Chốt với STREAM grain và cách so sánh trước khi hai bên triển khai aggregate. Contract hiện có hourly project all-access. Khi cần thêm page/hour, daily hay topN, DATA mô tả output version mới cùng fixture. STREAM quyết định cách chốt window và xử lý late-data. PLATFORM quyết định cách nạp và query các output đã publish.

## Cách bàn giao từng issue

Ghi đường dẫn file/commit và lệnh chạy từ repo root. Lưu evidence theo PB-ID, nêu snapshot/run, config, machine/runtime, expected/actual và giới hạn môi trường. Giữ dump/secret/runtime output ngoài Git. Chạy `python -X utf8 -m unittest discover -s tests -p "test_*.py" -v` và chạy thêm entry point thật của phần đã triển khai. Ghi riêng kết quả fixture và kết quả trên runtime phân tán. Để thành viên khác review theo acceptance criteria rồi cập nhật trạng thái khi đã có bằng chứng review.
