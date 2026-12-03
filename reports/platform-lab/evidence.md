# Bằng chứng triển khai PLATFORM đợt 1

Kiểm chứng ngày 03/12/2026 trên Docker Desktop Linux/amd64, engine 29.3.1.
Docker được cấp 22 CPU logic và 16.561.901.568 byte RAM. Tất cả container nằm
trên một host. Lệnh dựng lại, endpoint và giới hạn theo profile được ghi trong
[hướng dẫn lab](../../infra/platform/README.md).

| Issue | Kết quả đã quan sát | Phần nghiệm thu còn lại |
|---|---|---|
| PB-201 | Compose build và khởi động toàn bộ dịch vụ lab, volumes và resource limits được cấu hình | Đưa lên Kubernetes/cloud nếu đó là topology nhóm chọn và một người khác dựng lại |
| PB-202 | MinIO chạy thật. Hai role đọc đúng raw, checkpoint còn sau restart, ghi chéo prefix và xóa raw bị từ chối. Conditional duplicate trả 412 | Raw-publisher policy bị từ chối với `invalid condition key 's3:if-none-match'`. Cần backend/cơ chế enforce được review trước khi bàn giao credential publish cho DATA |
| PB-203 | Spark 3.5.7 có hai executor trên hai worker container. Read S3A raw probe một dòng, ghi/đọc lại tám dòng Parquet vào scratch namespace đã cấp quyền | Topology nhiều máy và chạy dataset benchmark thuộc bước sau |
| PB-501 | Kafka 3.9.1 chạy KRaft, smoke topic có một partition. Kafka CLI gửi/đọc qua listener trong lab. Python client Windows đọc đúng record từ listener host, partition 0 offset 0 | Chốt config topic/partitions/retention với PB-503 và kiểm tra từ producer/Spark consumer của STREAM |
| PB-601 | ClickHouse 25.8.1.5101 healthy. Superset 6.0.0 kết nối ClickHouse bằng user SELECT và query chart thành công | Người khác kiểm chứng dựng lại |
| PB-602 | DDL history/replay tách bảng, grain và khóa rõ. Loader giữ nguyên schema/version và khóa PB-301 cho hourly project. Có DDL draft detail/attention | Review mapping với DATA/STREAM, nhất là daily/page/topN và attention |
| PB-603 | Loader đã nạp Parquet do DATA sinh từ một giờ Wikimedia thật. Nạp lại vẫn 2 keys và 7.818.116 views. Fixture thử lỗi trước commit xác nhận không có dữ liệu partial | Review artifact và kiểm lại với output Spark trên hạ tầng chung |
| PB-609 | Có chart Superset đọc dữ liệu thật từ ClickHouse, so API với manifest khớp | Lần chạy này dùng curated PyArrow. Còn cần một run duy nhất nối raw publish trên MinIO → Spark batch → loader → chart để nghiệm thu xuyên suốt |
| PB-901 | Đã cập nhật topology, schema serving và trạng thái triển khai thực tế | Review DATA/STREAM và đối chiếu topology cuối khi replay chạy |

## Kiểm tra và dữ liệu chạy thật

- [Kết quả runtime](result.json) ghi Spark app ID, MinIO deny/restart, Kafka
  listener, ClickHouse load/retry và kết quả truy vấn Superset.
- Lỗi trước publish được tiêm ở ranh giới staging/commit với fixture PB-007.
  Sau lỗi, ClickHouse chưa hiển thị dòng nào cho run. Lần nạp lại thành công
  4 khóa, tổng 73 views. Lần thứ ba trả `ALREADY_PUBLISHED`.
- Bộ unit tests: `python -X utf8 -m unittest discover -s tests -p "test_*.py" -v`
  đạt 56 tests. Thêm ba bài kiểm tra từ chối manifest thiếu marker, file bị
  thay đổi và nhánh/path không hợp lệ trước khi ghi serving.

## Chạy lại tích hợp dữ liệu thật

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
