# Giao việc cho agent PLATFORM

**Mục tiêu.** Dựng môi trường tái lập cho DATA và STREAM, chạy batch xuyên suốt đến biểu đồ đầu tiên, sau đó tích hợp replay và bàn giao bằng chứng thí nghiệm. PLATFORM sở hữu runtime, quyền truy cập, bảng serving, loaders, dashboard và bộ tài liệu chạy lại.

**Mốc bắt đầu.** GitHub ngày 02/12/2026 có **18 issue PLATFORM đang mở** gồm 16 core và 2 stretch. PB-001, PB-002, PB-003, PB-005, PB-006 và PB-105 đã Closed. Dùng code nền tại commit `545f7bf` trên `feature/pb004-pb006-pb007-pb101-pb105-data-foundation`, hoặc nhánh mới hơn đã chứa commit đó. Làm trên nhánh riêng, ví dụ `codex/platform-runtime-serving`. Khi khởi động hãy đối chiếu issue/PR mới hơn. Nguồn trạng thái là [GitHub Issues](https://github.com/dtshsgsvietnam/BigData.Nhom_9.20261/issues).

## Prompt dùng ngay

**Prompt 1 — hạ tầng dùng chung và MVP batch.**

> Đọc `docs/work-platform.md`, repo và issue/PR mới hơn. Bạn sở hữu PLATFORM. Triển khai đợt 1, ưu tiên PB-201/202/203 và bàn giao runtime, storage, quyền truy cập cho DATA/STREAM sớm. Song song làm PB-601/602 và skeleton Kafka PB-501. Dùng fixture để kiểm DDL/loader trước, rồi ghép output thật PB-301 để chạy PB-603/609. Kiểm tra môi trường hiện có, viết manifests, chạy các lệnh đã đủ điều kiện và ghi evidence theo PB-ID. Khi thiếu runtime, quyền hoặc artifact từ role khác, làm phần chuẩn bị có thể kiểm chứng, ghi điều kiện chờ và tiếp tục các phần độc lập. Cuối lượt báo rõ endpoint/config references, run/command và các điều kiện nghiệm thu còn thiếu.

**Prompt 2 — tích hợp replay, thí nghiệm và tài liệu.**

> Tiếp tục trên nhánh PLATFORM từ đợt 1 trong `docs/work-platform.md`. Kiểm tra artifact đã bàn giao từ DATA/STREAM. Triển khai các phần đợt 2: replay loader, dashboard, hai benchmark PLATFORM, guide, evidence index và slide. Cập nhật PB-901 theo topology và output thật. Kiểm chứng retry/restart và giữ snapshot/run isolation. Dùng các result do DATA/STREAM sở hữu để tổng hợp, ghi phần đang chờ theo đúng PB-ID. Stretch chỉ làm sau core. Tự chạy test và ghi lệnh, artifacts, scope và các review còn chờ.

Nếu dùng một prompt, nối hai prompt và yêu cầu agent làm tới mốc xa nhất có artifact/runtime thật.

## Cơ sở đã có

- [Kiến trúc](architecture.md), [layout](storage-layout.md) và [policy generator](../storage/layout.py) định nghĩa `wao`, các prefix riêng theo snapshot/run/nhánh, raw create-only, manifest publish cuối và thu hồi quyền publisher. Chính sách đã được sinh và kiểm tra bằng mô hình local. PB-202 kiểm trên endpoint thật, gồm Spark đọc/ghi, conditional PUT và dữ liệu còn sau restart.
- [Contract v1](data-contract.md) cung cấp event, envelope và hourly output. GitHub PB-007 đã Closed. Repo vẫn ghi trạng thái review trong [config contract](../config/data-contract.json). Kiểm tra bằng chứng ký nhận khi chốt interface cho Kafka và serving.
- [Proof PB-005](../reports/pb007/proof.json) qua Python/SQLite có 14 valid rows, 73 views ở mỗi nhánh. [Protocol PB-006](benchmark-protocol.md) và [baseline local](../reports/pb006/contract-v1-baseline/validation.json) đã có. Kiểm chứng lại trên runtime thật ở từng issue.
- [Workflow](workflow.md) và [cấu hình owner](../config/owners.json) đã có từ PB-003. GitHub issue đã Closed. Dùng trạng thái và phân công thực tế khi theo dõi công việc tiếp theo.

## Đợt 1 — runtime và MVP batch

| Issue | Phụ thuộc trong issue | Việc làm và bằng chứng nghiệm thu |
|---|---|---|
| [PB-201 · #93](https://github.com/dtshsgsvietnam/BigData.Nhom_9.20261/issues/93) | PB-005 | Chọn Kubernetes/cloud theo tài nguyên có thật; đưa manifests/config vào `infra/`, ghim phiên bản, ghi topology, node/CPU/RAM/storage và hướng dẫn một người khác dựng lại. |
| [PB-202 · #94](https://github.com/dtshsgsvietnam/BigData.Nhom_9.20261/issues/94) | PB-201, PB-105 | Dựng MinIO/S3 với volume bền vững, phân quyền đúng prefix. Kiểm tra allowed/denied cho DATA/STREAM/Spark, conditional create, checkpoint tồn tại sau restart. Bàn giao endpoint, URI, các biến môi trường, cách cấp quyền, ví dụ read/write. Giữ secrets ngoài Git. |
| [PB-203 · #97](https://github.com/dtshsgsvietnam/BigData.Nhom_9.20261/issues/97) | PB-201, PB-202 | Môi trường Spark kết nối object storage và job mẫu qua nhiều executor/worker. Lưu app ID, placement, executor/worker resources, phiên bản và command submit. Phân biệt `local[2]` smoke và bằng chứng phân tán. |
| [PB-501 · #99](https://github.com/dtshsgsvietnam/BigData.Nhom_9.20261/issues/99) | PB-201, **STREAM PB-503** | Dựng broker, volumes/listeners và smoke network trước với topic lab. Sau PB-503, chốt topic/partitions/retention, kiểm đúng advertised listener từ producer và Spark consumer. Bàn giao bootstrap endpoint và script tạo/reset topic lab đã giới hạn phạm vi. |
| [PB-601 · #114](https://github.com/dtshsgsvietnam/BigData.Nhom_9.20261/issues/114) | PB-201 | Dựng ClickHouse/Superset, config có phiên bản, persisted volumes, health và truy vấn mẫu. Xác nhận Superset đọc được ClickHouse. |
| [PB-602 · #115](https://github.com/dtshsgsvietnam/BigData.Nhom_9.20261/issues/115) | PB-007, PB-005 | Chốt DDL detail/history/replay/attention và loader interface theo grain, version và keys đã thống nhất. Ghi snapshot/run/metric version, finalized marker, publish/retry semantics và query tránh cộng trùng. Review interface với DATA/STREAM. |
| [PB-603 · #116](https://github.com/dtshsgsvietnam/BigData.Nhom_9.20261/issues/116) | PB-601, PB-602, **DATA PB-301** | Batch loader đọc output đã commit. Nạp sample hai lần để so count/SUM/keys, thử lỗi giữa write/commit và retry. Kiểm tra phần query nhìn thấy và hành vi idempotent trên ClickHouse thực tế. |
| [PB-609 · #117](https://github.com/dtshsgsvietnam/BigData.Nhom_9.20261/issues/117) | PB-603 | Một chart Superset truy vấn output có lineage đầy đủ Wikimedia raw manifest → Spark → batch loader → ClickHouse. Lưu chart/query, run ID, marker, ảnh hoặc export có số đối chiếu từ source. |
| [PB-901 · #128](https://github.com/dtshsgsvietnam/BigData.Nhom_9.20261/issues/128) | PB-005, PB-602 | Soạn diagram, topology, data model và contracts khi đã có thiết kế serving. Đối chiếu lại code/output và review DATA/STREAM ở đợt 2 khi cả hai nhánh chạy. |

Mốc đợt 1 là chart batch với dữ liệu thật từ một snapshot mẫu. PB-501 đi song song. Đường batch có thể nghiệm thu trước khi STREAM có producer/consumer.

Lab ngày 03/12/2026 đã chạy đường batch này từ MinIO tới Superset bằng DATA
PB-301 trên PR #146, có phép thử lỗi trước publish và chạy lại. Xem
[kết quả từng issue](../reports/platform-lab/evidence.md) và các phụ thuộc nghiệm thu.

## Đợt 2 — replay, benchmark và bàn giao

| Issue | Phụ thuộc trong issue | Việc làm và bằng chứng nghiệm thu |
|---|---|---|
| [PB-604 · #118](https://github.com/dtshsgsvietnam/BigData.Nhom_9.20261/issues/118) | PB-601, PB-602, **STREAM PB-505/PB-506** | Chuẩn bị bằng finalized fixture khi chờ STREAM. Sau khi nhận checkpoint/restart và finalized output thật, chạy replay loader, thử retry/gián đoạn qua ranh giới ghi–load, đối chiếu keys/SUM và giữ cách chọn run để so batch-stream. |
| [PB-605 · #119](https://github.com/dtshsgsvietnam/BigData.Nhom_9.20261/issues/119) | PB-609, PB-604, **DATA PB-304/PB-405** | Dashboard overview/topN/time series/attention/page detail/language. Run, nhánh và range hiển thị rõ. Bắt đầu từ chart history, tích hợp replay và burst thật khi dữ liệu tương ứng sẵn sàng. |
| [PB-701 · #120](https://github.com/dtshsgsvietnam/BigData.Nhom_9.20261/issues/120) | PB-006, PB-603, **DATA PB-109** | So detail và pre-aggregate trên cùng engine/snapshot/phạm vi câu hỏi. Kết quả tương đương, có phép đo lặp/median và scan metrics nếu có. Ghi chi phí precompute riêng. |
| [PB-703 · #122](https://github.com/dtshsgsvietnam/BigData.Nhom_9.20261/issues/122) | PB-006, PB-203, **DATA PB-109/PB-301** | Ma trận 1/2/4 worker nếu tài nguyên thực cho phép. Lưu topology, placement, scripts, configs, correctness/repeats và speedup T1/Tn. Ghi rõ số worker thực và giới hạn lab. |
| [PB-902 · #129](https://github.com/dtshsgsvietnam/BigData.Nhom_9.20261/issues/129) | PB-201, PB-603, PB-604 | Viết phần setup/reset/rerun batch sớm. Ghép lệnh job DATA/STREAM và replay loader, ghi manifest, input/output và hướng dẫn reset phạm vi lab. Nhờ người khác dựng và chạy lại toàn bộ khi replay đã có. |
| [PB-903 · #130](https://github.com/dtshsgsvietnam/BigData.Nhom_9.20261/issues/130) | PB-701, PB-703, **DATA PB-702**, **STREAM PB-707/PB-806** | Tạo index run/log/commit/machine/config/dataset sớm. Ghép đủ năm thí nghiệm, kiểm tra số liệu và giới hạn với owner từng workload trước khi bàn giao PB-904. |
| [PB-906 · #133](https://github.com/dtshsgsvietnam/BigData.Nhom_9.20261/issues/133) | PB-903, **DATA PB-904** | Chuẩn bị outline về kiến trúc, attention và năm thí nghiệm. Chốt slide theo evidence/report cuối, chia phần nói ba role và thời lượng theo lớp xác nhận. Bàn giao cho STREAM PB-907. |
| [PB-S04 · #138](https://github.com/dtshsgsvietnam/BigData.Nhom_9.20261/issues/138) | Stretch, sau core | ClickHouse vs Druid trên cùng dữ liệu/query/hardware budget. Nêu lý do so và bằng chứng đo đủ. |
| [PB-S05 · #139](https://github.com/dtshsgsvietnam/BigData.Nhom_9.20261/issues/139) | Stretch, sau core | Prometheus/Grafana đầy đủ và dashboard tài nguyên hữu ích. Metric cơ bản cần cho PB-006/PB-701/PB-703 có thể thu ngay. |

## Ranh giới với STREAM và điểm cần chờ

| Hạng mục | PLATFORM sở hữu | STREAM sở hữu hoặc giao trước khi nghiệm thu |
|---|---|---|
| Kafka | PB-501 broker, persistence, listeners, kết nối và scripts topic lab | PB-503 topic/partition/key/envelope/1x. Chốt config cuối PB-501 sau PB-503. STREAM triển khai PB-502/PB-504. |
| Spark và checkpoint | PB-202/PB-203 storage/quyền/checkpoint bền vững, Spark runtime | PB-504 job consumer, PB-505 restart/offsets cùng run, PB-506 watermark và finalized output. |
| Raw snapshot | PB-202 cấp bucket/prefix và quyền publisher theo snapshot | DATA PB-106 publish manifest. STREAM PB-502 đọc snapshot đó và phát Kafka. |
| Replay serving | PB-604 nạp output finalized, kiểm retry và SQL; PB-605 dashboard | PB-505 và PB-506 bàn giao evidence restart, output URI/schema, completion rule và một run thật. PB-507 dùng batch output để đối chiếu. |
| Fault và benchmark | Cung cấp tài nguyên/metrics và thao tác hạ tầng cho bài lab; PB-701/PB-703 đo batch/serving | STREAM sở hữu replay-rate và fault PB-707/PB-801/PB-802/PB-804/PB-806, gồm kịch bản, thực thi, offsets, recovery và kết luận. |
| Hướng dẫn và trình bày | PB-901, PB-902, PB-903, PB-906 | STREAM cung cấp lệnh replay, kết quả thí nghiệm và semantics; dùng các artifact liên quan cho PB-905/PB-907. |

Các mốc cần STREAM là config cuối PB-501, kiểm chứng thật PB-604, phần replay của PB-605/PB-902 và kết quả thí nghiệm trong PB-903. PB-906 nhận phụ thuộc STREAM gián tiếp qua PB-903/PB-904.

## Cách bàn giao từng issue

Ghi commit/PR, manifests/config, lệnh từ repo root, app/run/snapshot ID, log/output và topology/resources thật. Lưu evidence theo PB-ID. Dùng [format evidence](evidence-format.md) cho các phép đo và ghi rõ số liệu do role nào tạo. Giữ credentials ngoài Git. Chạy `python -X utf8 -m unittest discover -s tests -p "test_*.py" -v` và bước smoke/integration của service vừa dựng. Ghi kết quả local riêng với kết quả trên runtime nhiều worker và để từng owner/reviewer xác nhận bằng chứng trước khi cập nhật trạng thái.
