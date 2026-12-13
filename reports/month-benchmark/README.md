# Kết quả Wikimedia tháng và các lát benchmark trên kind

## History 30 ngày

Snapshot `month-20260924-30d` đủ 720 giờ trong khoảng UTC `[2026-09-24 00:00, 2026-10-24 00:00)`. MinIO lưu 720 dump gốc. ClickHouse Local tổng hợp từng giờ, sau đó ClickHouse trên Kubernetes phục vụ dashboard Superset của lượt `hist-compact-720h`.

| Chỉ số | Kết quả |
|---|---:|
| Dump gốc gzip | 33.468.183.182 byte |
| Dump giải nén trước lọc project | 119.282.390.554 byte |
| Parquet tổng hợp trang/giờ EN/VI | 13.784.862.293 byte |
| Bản ghi EN/VI được tính | 1.467.327.504 |
| Lượt xem EN/VI | 5.877.792.009 |

[Manifest tháng](month-manifest.json), [xác nhận publish MinIO](month-publish.json) và [số liệu đã xác minh](dataset-size.json) dùng cùng SHA-256 manifest `05b949f2e39cd4ca00fcf18a2592a2a85dc6b28106a094111eec3a7b6fa70fa7`.

## Dữ liệu thí nghiệm

Các lát lấy nguyên file dump từ snapshot tháng. Mỗi lát có manifest riêng với khoảng UTC, tên file, kích thước và SHA-256 từng file.

| Snapshot | Khoảng UTC ngày 24/09/2026 | Dung lượng gzip | Phạm vi |
|---|---|---:|---|
| [`month-rate-1h`](month-rate-1h-manifest.json) | [00:00, 01:00) | 38.369.411 byte | Kafka replay và batch baseline |
| [`month-scale-6h`](month-scale-6h-manifest.json) | [00:00, 06:00) | 237.766.964 byte | Spark scale |
| [`month-layout-3h`](month-layout-3h-manifest.json) | [00:00, 03:00) | 114.788.167 byte | Partition Parquet và ClickHouse detail/aggregate |

Các phép đo thực hiện trên [một máy Docker Desktop](machine.txt) với hai [node Kubernetes kind](nodes.txt). Các pod dùng image `wao-jobs:0a42b30`. Namespace `wao-month-benchmark` chứa [runtime replay](pods.txt). Namespace `wao-month-spark-bench` chứa Spark và MinIO dành cho scale, cùng nằm trên máy demo với History tháng.

Để tái lập, lấy đúng các dump ghi trong manifest và kiểm SHA-256 trước khi tạo manifest cho snapshot mới. Làm theo [quy trình dựng namespace và publish](../../docs/run-project.md#2-dựng-dịch-vụ-và-publish-snapshot), sau đó giữ nguyên một snapshot con cho tất cả cấu hình của mỗi phép đo. Đổi namespace hoặc ID của lượt khi chạy lại. Giữ run ID, topic và checkpoint của chính lượt đang phục hồi.

## Replay 1 giờ

Baseline PyArrow và producer đều đọc `month-rate-1h`. [Baseline history](replay-baseline-history.json) gồm 2.053.352 bản ghi EN/VI và 8.282.398 lượt xem. Mỗi lượt có topic Kafka mới, 4 partition và 1 bản sao, 2 worker Spark, trigger 5 giây, tối đa 50.000 offset/lượt xử lý và lấy mẫu lag mỗi 2 giây. Lag bằng tổng offset cuối Kafka trừ tổng offset Spark đã commit.

| Factor yêu cầu | Kafka ACK/giây | Spark commit/giây trong lúc phát | Lag đỉnh | Xu hướng lag (bản ghi/giây) | Drain sau khi phát xong |
|---:|---:|---:|---:|---:|---:|
| [60×](month-rate-f60/rate.json) | 5.652 | 4.613 | 378.957 | +859 | 85,77 giây |

Lượt 60× nhận ACK cho toàn bộ 2.053.352 bản ghi, lag về 0 và [đối soát History/Replay](month-rate-f60/hourly-compare.json) trả về `MATCH`. [Đối chiếu Top 20](month-rate-f60/topn.json) chạy sau khi chốt kết quả, bên ngoài pha đo throughput. Factor đặt lịch phát theo thời gian sự kiện. Cột ACK/giây phản ánh tốc độ đo thực tế.

### Mẫu cố định để so các tốc độ

Lấy mỗi dòng thứ tư từ cùng dump Wikipedia 00:00–01:00 UTC, giữ nguyên nội dung dòng. Mẫu có 1.098.529 dòng raw, trong đó parser nhận 513.339 bản ghi EN/VI với 2.144.915 lượt xem. [Nguồn và cách lấy mẫu](replay-sample-lineage.json), [manifest](replay-sample-manifest.json) và [history baseline](replay-sample-history.json) cố định input cho mọi factor. Manifest đánh dấu `synthetic: true` để phân biệt file trích với dump gốc.

| Factor | Kafka ACK/giây | Spark commit/giây trong lúc phát | Lag đỉnh | Xu hướng lag sau 30 giây (bản ghi/giây) | Drain |
|---:|---:|---:|---:|---:|---:|
| [15×](month-sample-f15/rate.json) | 2.138 | 2.081 | 33.213 | +27 | 15,62 giây |
| [30×](month-sample-f30/rate.json) | 4.275 | 4.075 | 116.289 | −583 | 20,83 giây |
| [60×](month-sample-f60/rate.json) | 6.204 | 4.921 | 150.839 | +737 | 36,49 giây |

Cả ba lượt ACK đủ 513.339 bản ghi, khớp History và kết thúc với lag 0. Hồi quy tuyến tính trên các mẫu lag từ giây thứ 30 đến lúc producer kết thúc cho thấy lag giảm ở khoảng 4.275 ACK/giây và tăng ở khoảng 6.204 ACK/giây. Hai mức này khoanh vùng điểm nghẽn quan sát được trên mẫu và cấu hình đã thử. Mỗi factor có một lượt đo. [CSV tổng hợp](replay-rate.csv) ghi cả xu hướng trong toàn pha phát và xu hướng sau 30 giây.

Lượt đầy đủ 12× bị gián đoạn khi Docker/WSL mất phản hồi lúc bài chuẩn bị ClickHouse chạy đồng thời. Bảng so sánh dùng các lượt hoàn tất trên cùng mẫu sau khi khôi phục cụm. Bằng chứng 60× trên file đủ một giờ được giữ thành lượt riêng.

### Recovery từ checkpoint

Lượt lỗi dùng lại mẫu và cấu hình 60×. Spark đã commit batch 2 thì tiến trình bị dừng sau khi ghi partial batch 3, trước commit. Query khởi động lại sau khi producer kết thúc và giữ cùng checkpoint. Từ lúc tiêm lỗi đến commit đầu quan sát được là **69,19 giây**, trong đó từ lúc query khởi động lại đến commit là **12,28 giây**. Lượt lỗi chốt kết quả sau **143,96 giây** kể từ lúc tiêm lỗi.

Hai lượt khớp **513.339 bản ghi, 2.144.915 lượt xem, 0 cửa sổ thiếu và 0 khóa trùng**. [Mốc thời gian và offset](month-sample-f60-fault/summary.json) · [Đối chiếu baseline/recovery](recovery-parity.json).

### Thay Spark worker trong lúc replay: 2 → 1 → 2

Chạy một lượt trên kind với `month-rate-quarterhour`, cùng một topic và
cùng factor 30× (trung bình toàn lượt 4.275 ACK/s). Script xác nhận cả số
worker của Spark master và số worker có executor trong cùng ứng dụng
`app-20261211161146-0000`. Số đo chỉ lấy khi producer còn gửi. Tốc độ gửi
thực tế dao động dù không thay cấu hình producer.

| Pha | Kafka nhận (bản ghi/s) | Spark commit (bản ghi/s) | Lag đầu → cuối pha |
| --- | ---: | ---: | ---: |
| 2 worker ban đầu | 3.975 | 2.711 | 17.245 → 41.057 |
| Còn 1 worker | 4.606 | 0 | 50.055 → 145.537 |
| Trở lại 2 worker | 4.351 | 2.400 | 140.111 → 180.741 |

Không có micro-batch hoàn tất trong khoảng đo 20,73 giây với một worker.
Khi worker thứ hai trở lại, commit xuất hiện trở lại, nhưng tốc độ vào
vẫn cao hơn tốc độ commit trung bình trong pha này nên lag chưa giảm đều.
Lượt chạy đạt đỉnh 222.965 bản ghi tồn và ghi nhận lag về 0 sau 73,06 giây
tính từ lúc producer gửi xong. Replay và History cùng **2.144.915 views**,
ACK đủ **513.339 bản ghi**, 0 cửa sổ thiếu và 0 khóa trùng. Cả hai worker
nằm trên một máy vật lý. Một lần đo ngắn cho thấy hành vi trong lần giảm
worker này, chưa tách riêng chi phí mất executor và năng lực ổn định của
một worker.

[Kết quả theo pha](worker-replay-2-1-2/result.json) ·
[Mẫu lag](worker-replay-2-1-2/lag.jsonl) ·
[Mốc worker](worker-replay-2-1-2/workers.jsonl) ·
[Đối chiếu History](worker-replay-2-1-2/hourly-compare.json) ·
[Cách demo](../../docs/demo-worker-replay.md)

Lượt lặp ngày 12/12/2026 (`class-workers-20261212-092024-d9df73`) cũng
đi đủ 2/1/2 với cùng một ứng dụng, ACK đủ 513.339 bản ghi, khớp History
2.144.915 views và lag về 0. Trong pha một worker, lag tăng từ 36.155 lên
71.942. Trong cửa sổ ngắn sau khi trở lại hai worker, lag vẫn tăng.
Từ khi producer kết thúc đến lag 0 là 142,14 giây. Factor vẫn là 30× nhưng
tốc độ ACK trung bình của lượt này là 1.667,7/s. Không so hai lượt như
phép đo giữ nguyên throughput.

[Số liệu theo pha](worker-replay-2-1-2-repeat/result.json) ·
[Đối soát](worker-replay-2-1-2-repeat/hourly-compare.json) ·
[Chuỗi lag](worker-replay-2-1-2-repeat/lag.jsonl) ·
[Mốc worker](worker-replay-2-1-2-repeat/workers.jsonl)

## Scale Spark 1/2/4 worker

Spark 3.5.7 đọc cùng 12 file Parquet từ MinIO, tổng dung lượng 1.007.983.116 byte. Phép đo chạy `COUNT(*)` và `SUM(views)` theo project, dùng 1 core và 768 MiB mỗi executor. Mỗi cấu hình chạy 2 warm-up và 5 lượt đo. Đồng hồ bắt đầu lúc đọc Parquet và dừng sau khi driver nhận kết quả.

| Spark worker | Trung vị | Speedup so với 1 worker |
|---:|---:|---:|
| 1 | 2,346 giây | 1,00× |
| 2 | 1,994 giây | 1,18× |
| 4 | 2,063 giây | 1,14× |

Cả ba cấu hình cho đúng 12.014.467 bản ghi và 47.026.797 lượt xem. Mỗi executor đều thực thi task. Cấu hình 2 worker có trung vị tốt nhất trong phép đo này. Cả bốn pod ở lần 4 worker nằm trên cùng node kind.

Khi chuẩn bị Parquet, tiến trình PyArrow đã ghi đủ partition nhưng lần đọc lại toàn bộ bị dừng ở giới hạn 6 GiB. Bước xác minh sau đó đọc từng partition, đối chiếu số dòng và tổng views theo file nguồn với [báo cáo parser](scale-parser-reports.json), rồi đếm chính xác event ID duy nhất trên một cột. [Manifest curated](spark-scale/curated-manifest.json), [xác nhận nạp MinIO](scale-stage.json), [kết quả từng lượt Spark](spark-scale/result.json) và [vị trí pod](spark-scale/placement-4.txt) lưu cấu hình và kết quả gốc.

## ClickHouse detail và aggregate trên 3 giờ

Cả hai truy vấn tính views theo giờ và project cho phạm vi 00:00–03:00 UTC ngày 24/09/2026. Kết quả khớp 6 dòng tổng hợp với 25.497.411 lượt xem. Đo 2 cặp warm-up và 5 cặp chính thức, mỗi query dùng 2 thread và tắt query cache.

| Đầu vào ClickHouse | Trung vị | Dòng engine đọc | Byte engine đọc |
|---|---:|---:|---:|
| Detail | 197,49 ms | 6.172.419 | 395.034.939 |
| Aggregate | 5,19 ms | 6 | 580 |

Aggregate nhanh hơn **38,05×** với truy vấn này. Tốc độ trên chỉ tính thời gian truy vấn sau khi dữ liệu đã được nạp. [Từng cặp đo và kết quả đối chiếu](serving-detail-vs-aggregate.json).

## Layout Parquet trên 3 giờ

PyArrow kiểm SHA-256 nội dung logic của cả hai layout, cùng 6.172.419 bản ghi và 25.497.411 lượt xem. Layout theo ngày/project ghi 2 file. Layout theo ngày/giờ/project ghi 6 file. Ba truy vấn dùng 2 cặp warm-up và 5 cặp đo, tổng 42 mẫu gồm cả warm-up.

| Truy vấn | Ngày/project | Ngày/giờ/project |
|---|---:|---:|
| Một giờ, một project | 82,51 ms | 42,61 ms |
| Tổng trên các giờ có trong ngày, một project | 165,86 ms | 166,36 ms |

Với truy vấn một giờ, cả hai layout mở một file. Dung lượng file được chọn giảm từ 510,74 MB xuống 170,44 MB nhờ tách theo giờ. Khi truy vấn cả ngày, layout theo giờ mở 3 file và hai trung vị gần bằng nhau. Tập này chứa 3 giờ trong ngày, và phép đo chạy PyArrow trên filesystem local.

Lần chuẩn bị layout ban đầu bị dừng ở giới hạn RAM. Bản sửa ghi dữ liệu Arrow tạm ra đĩa khi tính checksum và cho digest giống cách cũ trên mẫu kiểm tra rỗng và mẫu 4.096 dòng. Hồ sơ ghi lại [mã SHA-256 của nguồn đã chạy](layout-benchmark/sources.json), [manifest của hai layout](layout-input-manifest.json), [số đo](layout-benchmark/summary.json) và [kết quả validator](layout-benchmark/validation.json).

## Mở lại dashboard History đã lưu

Bằng chứng Attention: [ca Sebastian Croft](attention-case-sebastian-croft.json)
trích từ kết quả lượt 30 ngày, giữ cấu hình metric, các đợt burst và 24
điểm theo giờ UTC của ngày 01/10/2026 để tái kiểm con số ngay từ repo.

Bật Docker Desktop và giữ lệnh port-forward trong một tab PowerShell. Chạy từ thư mục repo.

```powershell
kubectl --kubeconfig data/platform-lab/kind/kubeconfig -n wao-month-20260924-30d port-forward svc/superset 18090:8088
```

Mở [History 30 ngày](http://127.0.0.1:18090/superset/dashboard/1/) khi thấy dòng `Forwarding from ...`. Nếu cổng đang bận vì port-forward của namespace này đã chạy, dùng lại tab trình duyệt. Có thể đổi cổng local nếu đang có dịch vụ khác dùng 18090.

Dashboard History trình bày kết quả phân tích tháng. Để xem hai biểu đồ lượt xem History và Replay cho cùng lát 1 giờ, mở tab PowerShell thứ hai.

```powershell
kubectl --kubeconfig data/platform-lab/kind/kubeconfig -n wao-month-benchmark port-forward svc/superset 18092:8088
```

Mở [History/Replay 1 giờ](http://127.0.0.1:18092/superset/dashboard/1/). [Kết quả tạo dashboard](replay-dashboard.json) lưu ID bảng và thông tin so khớp. Độ trễ, ACK rate, Kafka lag và speedup nằm trong các file benchmark và có thể trình chiếu trực tiếp khi offline. Hai dashboard mở lại từ volume đã lưu. Xem [hướng dẫn chạy replay và phục hồi](../../docs/run-project.md#4-replay-và-phục-hồi).
