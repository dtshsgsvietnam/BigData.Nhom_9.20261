# Kiểm chứng DATA, Kafka và replay trước demo

Ngày 05/12/2026. Nhánh `codex/demo-integration`, dựa trên `feature/dev` tại
`4817cdf`. Lab Windows 11 dùng Docker Linux, Spark 3.5.7 hai worker trên một
host, MinIO, Kafka KRaft một broker, ClickHouse và Superset. Chạy DATA cục bộ
bằng Python 3.12 và PyArrow 19.0.1. [Kết quả và định danh run](demo-integration.json)

## Bảy issue trong đợt kiểm tra

| Issue | Kết quả kỹ thuật |
|---|---|
| PB-103 | Fixture chung có 27 dòng. Parser nhận 14 dòng, loại 9 dòng lỗi và bỏ 4 dòng ngoài scope, tổng 73 views. Replay từ Kafka qua Spark dùng parser cùng code với batch và khớp trên excerpt. |
| PB-106 | Đã publish dump thật `platform-data-sample-v1`. Chạy lại xác minh gzip và manifest theo hash, không có PUT mới. Thử ghi sau thu hồi quyền trả 403. [Kết quả publish lần đầu](phase2.json) |
| PB-108 | Có số đo raw và Parquet thật từ mẫu một và hai giờ. Dự phóng 24 giờ khoảng 9,35–9,45 GiB, 336 giờ khoảng 130,92–132,37 GiB với hai layout và aggregate. Chọn 24 giờ làm pilot. [Báo cáo capacity](../pb108/evidence.md) |
| PB-501 | Producer gửi 12 event qua listener host. Spark đọc qua listener nội bộ, topic theo run có bốn partition và retention cố định. Hai executor được cấp trên hai worker của lab. |
| PB-109 | Freeze trả `FROZEN_SYNTHETIC_VALIDATION` với fixture 192 giờ. Freeze production kiểm provenance, phạm vi PB-004 và giờ có đủ baseline. Còn thiếu run Wikimedia thật để xuất `FROZEN_PRODUCTION`. |
| PB-304 | Chạy long-tail và so EN/VI trên một giờ đầy đủ, mẫu số 7.818.116 views. Fixture kiểm báo cáo ngày/tuần, giờ đủ dữ liệu có 0 views và giờ thiếu. Còn thiếu dữ liệu thật đủ các khung giờ ngày/tuần để diễn giải. |
| PB-405 | Fixture sinh 2 case `short_lived`, 1 `sustained`, 1 `recurring`. Còn thiếu historical case Wikimedia thật có baseline 168 giờ và diễn giải theo case. |

## Replay, checkpoint và serving

Cả hai run replay dùng raw excerpt `platform-wikimedia-excerpt-history-004`
và đối chiếu history `agg-e2e-history-004`. Excerpt gồm 12 dòng trong một giờ.

- `demo-stream-baseline-001` drain đến batch 2 và ClickHouse trả `MATCH`.
- `demo-stream-fault-001` commit batch 0, dừng driver ở batch 1 sau khi ghi
  sink. Driver mới chạy tiếp batch 1 với cùng query ID và checkpoint, sau đó
  drain. `MATCH` với history và với baseline. Cả hai replay có 2 dòng aggregate,
  13 views, 0 cửa sổ thiếu, 0 khóa trùng. Nạp lại vào ClickHouse trả
  `ALREADY_PUBLISHED`.
- Hai chart Superset đọc ra `en=7`, `vi=6` trên cả hai nhánh. Dashboard của lab
  tại [Superset](http://127.0.0.1:18088/superset/dashboard/6/).
- Cấu hình Compose cho máy điều phối và worker từ xa đã qua `config`. Cần thêm
  máy B để kiểm tra placement và chạy lại replay xuyên host. [Hướng dẫn](../../docs/demo-multi-host.md)

## Chạy lại

Các lệnh DATA chạy từ repo root. Tạo workspace mới để lưu một lượt kiểm độc lập.

```powershell
python -X utf8 -m scripts.run_data_pipeline --workspace data/platform-lab/demo-data-fixture-003
$store = 'data/platform-lab/data-integration/wao'
$raw = "$store/raw/snapshots/platform-data-sample-v1/manifest.json"
$curated = "$store/curated/history/platform-data-sample-v1/curated-platform-001"
$quality = 'data/platform-lab/demo-real-quality-001.json'
./infra/platform/publish-data-snapshot.ps1 -Manifest $raw -Scope scope-data-hour-001 -RunId data-hour-001
python -X utf8 -m processing.quality --curated-dir $curated --raw-manifest $raw --out $quality
python -X utf8 -m processing.capacity --curated-manifest "$curated/output_manifest.json" --raw-manifest $raw --out data/platform-lab/demo-real-capacity-001.json
python -X utf8 -m processing.analytics --aggregate-dir "$store/outputs/history/platform-data-sample-v1/agg-platform-001" --quality-report $quality --out data/platform-lab/demo-real-analytics-001.json
python -X utf8 -m unittest discover -s tests
python -X utf8 -m unittest discover -s tests/stream
```

Lệnh replay nằm trong [README_STREAM](../../README_STREAM.md#3-chuẩn-bị-minio--kafka--compose),
gồm tạo topic, drain, export/so với history và thử dừng driver ở mục B2. Tạo
dashboard sau khi load hai nhánh với `python -m dashboard.create_run_dashboard
--snapshot <snapshot> --history-run <history-run> --replay-run <replay-run>`.
Các đường dẫn log trong JSON chỉ đến artifact cục bộ của lượt thử.
