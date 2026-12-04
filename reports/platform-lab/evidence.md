# Bằng chứng triển khai PLATFORM đợt 1

Kiểm chứng ngày 03/12/2026 trên Docker Desktop Linux/amd64, engine 29.3.1.
Docker được cấp 22 CPU logic và 16.561.901.568 byte RAM. Tất cả container nằm
trên một host. Lệnh dựng lại, endpoint và giới hạn theo profile được ghi trong
[hướng dẫn lab](../../infra/platform/README.md).

Lượt tiếp theo kiểm chứng handoff raw đầy đủ, loader replay, dashboard hai
nhánh và phép đo PB-701. Xem [kết quả ngày 04/12](phase2.md).

| Issue | Kết quả đã quan sát | Phần nghiệm thu còn lại |
|---|---|---|
| PB-201 | Compose chạy các dịch vụ lab với giới hạn và volume riêng. kind v1.34.0 có control-plane và worker, job worker ghi/đọc lại PVC 128 MiB | Thành viên khác dựng lại từ hướng dẫn và review |
| PB-202 | PUT raw ký điều kiện và checksum, duplicate trả 412, issuer bị thu hồi. Hai role đọc cùng raw; history/replay ghi checkpoint riêng và đọc lại sau restart | DATA/PLATFORM duyệt cách bàn giao cho PB-106. Policy native `s3:if-none-match` trên Community 2025-09-07 vẫn chưa cài được |
| PB-203 | Spark 3.5.7 chạy trên hai worker container. Probe đọc/ghi S3A. App Spark của run batch tiếp tục ghi nhận hai executor và xuất Parquet đã kiểm | Thành viên khác review cấu hình, log và output |
| PB-501 | Kafka 3.9.1 KRaft đã thử tạo/reset topic lab. Windows consumer và Spark Structured Streaming đọc đúng partition 0, offset 0 | Tích hợp theo topic/partition/retention PB-503 và test với job STREAM |
| PB-601 | ClickHouse 25.8.1.5101 và Superset 6.0.0 truy vấn thành công. Khởi động lại hai service vẫn thấy chart và số liệu cũ | Thành viên khác dựng lại và review |
| PB-602 | DDL detail/history/replay/attention, mapping phiên bản và khóa; query đối chiếu phát hiện hai key history thiếu replay | DATA/STREAM chốt mapping, review và cung cấp finalized replay |
| PB-603 | Parquet từ Spark đã thử lỗi giữa staging/publish. Sau lỗi có 0 dòng, chạy lại hai lần vẫn 2 khóa và 13 views | Thành viên khác review; DATA PB-301 xác nhận artifact được dùng |
| PB-609 | Hai lần chạy MinIO → Spark → ClickHouse → Superset, mỗi lần khớp 13 views trên 12 dòng Wikimedia thật | Thành viên khác kiểm run, query và artifact |
| PB-901 | Sơ đồ lab và sơ đồ hai nhánh cập nhật theo topology, bảng và luồng thực tế | DATA/STREAM review |

## Kiểm tra và dữ liệu chạy thật

- [Kết quả tích hợp Wikimedia](integration.json) ghi raw manifest và checksum,
  app ID và placement, phép thử retry/restart và kết quả truy vấn Superset.
- [Kết quả runtime lần đầu](result.json) giữ các probe S3A, Kafka, ClickHouse và
  chart PyArrow từ một giờ đầy đủ.
- Lỗi trước publish được tiêm ở ranh giới staging/commit với fixture PB-007.
  Sau lỗi, ClickHouse chưa hiển thị dòng nào cho run. Lần nạp lại thành công
  4 khóa, tổng 73 views. Lần thứ ba trả `ALREADY_PUBLISHED`.
- Bộ unit tests: `python -X utf8 -m unittest discover -s tests -p "test_*.py" -v`
  đạt 56 tests. Thêm ba bài kiểm tra từ chối manifest thiếu marker, file bị
  thay đổi và nhánh/path không hợp lệ trước khi ghi serving.

## Chạy lại luồng MinIO đến chart Superset

Dùng checkout DATA từ [commit đã dùng](https://github.com/dtshsgsvietnam/BigData.Nhom_9.20261/commit/ebd807d291875a3217676b26ed434022d598e860).
Giữ checkout đó đọc riêng và cài thư viện cho lab trước khi chạy.

```powershell
python -m pip install --target data/platform-lab/python -r infra/platform/requirements.txt
./infra/platform/batch-check.ps1 -DataCheckout data/platform-lab/data-pr146 -Run 003
```

Mẫu 12 dòng lấy từ [excerpt PB-101](../../tests/fixtures/wikimedia-observed/excerpt.txt),
thuộc giờ 23:00 UTC ngày 30/09/2026. Manifest đánh dấu đây là bản trích. Mỗi
lần chạy dùng snapshot/run riêng và thư mục scratch riêng. Superset trả en
7 views và vi 6 views. Chart 3 của run đầu tiếp tục truy vấn được sau khi
restart ClickHouse và Superset. Run thứ hai dùng lệnh tái lập và tạo chart 4.
Các chart và URL local hoạt động khi lab đang chạy.

## Chạy lại đối chiếu PyArrow một giờ đầy đủ

Dùng [commit DATA trên PR #146](https://github.com/dtshsgsvietnam/BigData.Nhom_9.20261/commit/ebd807d291875a3217676b26ed434022d598e860)
đã được xuất vào thư mục đọc riêng ngoài Git. Source là file Wikimedia
`pageviews-20261001-000000.gz`, bytes/hash đã có trong [PB-101](../pb101/survey.json).
Lần chạy dùng Python 3.12.12 Linux và PyArrow 26.0.1. Các bước trong checkout DATA
được mount read-only. `/raw` chứa dump, `/output` là vùng ghi thử nghiệm.

```sh
python -m ingestion.manifest --snapshot-id platform-data-sample-v1 --source-dir /raw --backend local --store-root /output
python -m processing.batch_curated --manifest /output/wao/raw/snapshots/platform-data-sample-v1/manifest.json --output-root /output --run-id curated-platform-001 --engine pyarrow
python -m processing.batch_aggregates --curated-dir /output/wao/curated/history/platform-data-sample-v1/curated-platform-001 --output-root /output --run-id agg-platform-001
```

Kết quả curated 1.946.543 dòng. Parquet hourly có hai dòng hợp lệ cho en/vi trong
giờ 23:00 UTC ngày 30/09/2026. Sau khi mount host output vào
`data/platform-lab/data-integration`, chạy trên checkout PLATFORM:

```powershell
$manifest = 'data/platform-lab/data-integration/wao/outputs/history/platform-data-sample-v1/agg-platform-001/aggregate_manifest.json'
python -X utf8 -m serving.load_history --manifest $manifest --env-file data/platform-lab/.env
python -X utf8 -m serving.load_history --manifest $manifest --env-file data/platform-lab/.env
python -X utf8 -m dashboard.create_batch_chart --snapshot platform-data-sample-v1 --run-id agg-platform-001
```

Chart lab của lần này có ID 2, xem tại `http://127.0.0.1:18088/explore/?slice_id=2`
khi lab còn chạy. ID tại môi trường khác do Superset cấp. Tất cả secret và
runtime output nằm dưới `data/platform-lab/`. Bước deployment và issue review
trên GitHub được ghi riêng khi có bằng chứng.
