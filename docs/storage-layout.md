# PB-105 — Raw / curated / aggregate / checkpoint layout v1

Trạng thái: layout, service permissions và local reference đã có. MinIO lab đã
kiểm chứng quyền theo prefix và dữ liệu sau restart. Bản server community đã
thử từ chối condition key `s3:if-none-match` của raw-publisher. Xem [bằng chứng
PLATFORM](../reports/platform-lab/evidence.md) trước khi publish raw thật.
PB-007 chưa ký nhận; đổi schema phải review đồng bộ contract/layout/jobs/loader.

## 1. Bucket, key và đường dẫn

Một bucket logic **`wao`**, private. Endpoint/credentials ở môi trường triển khai,
không hardcode trong config. Nguồn cấu hình:
[storage-layout.json](../config/storage-layout.json). Validator đối chiếu raw,
output và checkpoint với [architecture.json](../config/architecture.json), giữ
nguyên các URI PB-005 đã thống nhất.

| Namespace | Key prefix trong bucket `wao` |
|---|---|
| Raw chung | `raw/snapshots/{snapshot_id}/` |
| Curated history | `curated/history/{snapshot_id}/{run_id}/` |
| Curated replay | `curated/replay/{snapshot_id}/{run_id}/` |
| Aggregate history | `outputs/history/{snapshot_id}/{run_id}/` |
| Aggregate replay | `outputs/replay/{snapshot_id}/{run_id}/` |
| Batch progress | `checkpoints/history/{snapshot_id}/{run_id}/` |
| Streaming state | `checkpoints/replay/{snapshot_id}/{run_id}/` |
| Evidence | `evidence/{experiment_id}/{snapshot_id}/{run_id}/` |

`snapshot_id`/`run_id`/`experiment_id` là một path component ASCII an toàn, không
slash, wildcard hoặc traversal. Raw không chứa run ID để hai nhánh dùng cùng
snapshot. Các namespace còn lại chứa cả snapshot và run; đổi run không ghi đè
run cũ. Không cho template prefix bằng nhau hoặc lồng vào nhau.

Trong raw giữ tên file dump gốc và `manifest.json` ở root snapshot. Manifest
liệt kê đúng file/checksum/giờ UTC, không dùng bucket listing để tự chọn input.
Curated production dự kiến Parquet với các key con như
`event_date=2026-11-01/hour=00/project=en/part-00000.parquet`; aggregate có
`metric=hourly_views/event_date=2026-11-01/part-00000.parquet`.
Partition layout cuối thuộc PB-207, schema thuộc PB-007, chưa có file Parquet
production. Namespace `aggregate_*` dùng lại `outputs/*`; PB-005 proof đang ghi
event-level JSON, PB-105 chỉ kiểm tra ranh giới, không coi sample JSON là aggregate.

Streaming checkpoint có query directory con, ví dụ `query=hourly-v1/`; dành
riêng cho một query version. Batch progress là sổ tiến độ, không phải Spark
streaming state. Producer hiện read-only; nếu cần producer progress phải thêm
prefix riêng được review, không ghi chung vào query checkpoint của consumer.

## 2. Snapshot raw bất biến và publish

1. Tải dữ liệu vào vùng tạm local riêng của ingestion, kiểm tra đủ file/checksum.
2. PLATFORM cấp credential publisher có scope đúng **một snapshot**. Publish
   từng key bằng create-only `If-None-Match: *`; không HEAD rồi PUT vô điều kiện.
3. Đối chiếu file checksums, ghi `manifest.json` create-only **cuối cùng**. Hai
   nhánh chỉ đọc snapshot đã có manifest hợp lệ.
4. Khi publish xong, **thu hồi quyền write/credential publisher của snapshot**.
   Mọi job xử lý/replay/loader chỉ có quyền đọc raw. Không thêm file vào snapshot
   đã publish; sửa dữ liệu tạo `snapshot_id` mới.
5. Khi duplicate key, partial upload, checksum sai hoặc manifest sai: fail run,
   giữ log; không tự overwrite/xóa snapshot. Resume ingestion trước publish
   chỉ chấp nhận file tồn tại nếu checksum trùng; downloader thực hiện ở PB-102.

Conditional PUT bảo vệ trùng key, nhưng không tự ngăn thêm key sau manifest;
thu hồi publisher là bước bắt buộc của publish production. Local reference
chặn cả overwrite lẫn append sau manifest và dùng exclusive create trước đó.

Policy publisher sinh ra chỉ hỗ trợ single-part PUT có condition. Multipart,
copy và SDK upload tự chia part chưa được chứng nhận; phải bổ sung/test riêng
ở PB-202/PB-106 trước khi dùng. AWS hỗ trợ policy condition cho conditional
writes, và MinIO có conditional request support; phải kiểm tra condition key
trên đúng version server đã chọn. Không bỏ condition để làm upload chạy được.
Nguồn: [AWS conditional writes](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html),
[AWS policy enforcement](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes-enforce.html),
[MinIO API compatibility](https://docs.min.io/aistor/developers/s3-api-compatibility/).

Versioning/Object Lock là lớp bảo vệ bổ sung, không thay bước publish: versioning
vẫn có thể tạo version mới cùng key. Nếu bật Object Lock cho bucket dùng chung,
không đặt default retention khóa cả checkpoint; PLATFORM phải thiết kế retention
riêng cho raw, test trên runtime và giữ quyền retention ngoài job credentials.
Object Lock bảo vệ object version, không tự đóng toàn bộ snapshot namespace.
Nguồn: [MinIO Object Lock](https://github.com/minio/minio/blob/master/docs/bucket/retention/README.md).

## 3. Quyền truy cập service

Role GitHub không phải credential. Mỗi service dùng principal riêng, chỉ nhận
policy có snapshot/run đã render; không attach thêm policy write rộng hơn.

| Principal | Read | Write | Delete |
|---|---|---|---|
| raw-publisher | Raw snapshot đang publish | Raw create-only, thu hồi sau publish | Không |
| history-processor | Raw + curated/output/checkpoint history của run | Curated/output/checkpoint history | Chỉ checkpoint history |
| replay-producer | Raw snapshot | Không | Không |
| replay-processor | Curated/output/checkpoint replay của run | Curated/output/checkpoint replay | Chỉ checkpoint replay |
| history-loader | Output history của run | Không trên object storage | Không |
| replay-loader | Output replay của run | Không trên object storage | Không |
| benchmark-recorder | Raw, curated/output hai nhánh, evidence trong scope | Chỉ evidence | Không |

Query consumer đọc Kafka, không cần raw write hay quyền history. Loader có
credential ClickHouse riêng cho bảng nhánh mình; policy S3 không cấp quyền DB.
Dashboard đọc serving, không nhận credential publisher/checkpoint.

Policy generator tạo prefix-scoped ListBucket, GetBucketLocation và object
permissions; explicit Deny xóa raw/version và Deny Put raw cho service khác
publisher. Không sinh quyền admin, IAM, retention hoặc DeleteObjectVersion cho
checkpoint. Platform deploy/admin là đường quản trị riêng, không dùng cho jobs.
Các policy là reference identity policies, không chứng minh server đã enforce.

## 4. Vòng đời output và checkpoint

Curated/aggregate ghi vào run riêng; chỉ publish run manifest và `_SUCCESS`
sau commit + validation. Loader chỉ nhận output hoàn tất theo PB-602. Không
sửa output đã finalized; retry loader phải idempotent theo run. Các completion
marker này là contract triển khai tiếp theo, chưa có Spark commit protocol local.

Checkpoint giữ suốt run và các bài recovery. Không đặt lifecycle xóa checkpoint
trong khi còn job/fault experiment. Reset tạo run mới; restart dùng run cũ và
schema/query/config tương thích. Dọn run cũ chỉ sau khi giữ evidence và có quyết
định cleanup; không cấp quyền delete raw cho job để tiện reset.

## 5. Kiểm chứng và nghiệm thu

```powershell
python -X utf8 scripts/verify_storage.py --workspace data/pb105-local-001
```

Workspace phải mới. Lệnh sinh object tree local, bảy policy JSON đã render và
`result.json`. Hai raw reader phải nhận cùng byte/checksum; tám thao tác sai bị
từ chối: ghi chéo nhánh, loader sửa output, raw overwrite/append/delete và producer
ghi raw. Thư viện local kiểm tra access model, không thay IAM policy simulator.

Trước nghiệm thu hạ tầng phải chạy với từng credential thật: allowed PUT/GET,
cross-branch deny, raw conditional duplicate deny, raw delete/version-delete
deny, revoke publisher rồi append deny, checkpoint restart và policy scope đúng
run. Lưu server version, policy hashes, lệnh/status/log; không đưa secret vào log.
Cần DATA/STREAM ký nhận path/contract và một thành viên khác review.

Bằng chứng local và checklist: [PB-105](../reports/pb105/evidence.md).
