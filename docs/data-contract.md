# PB-007 — Shared contract v1

Triển khai candidate version 1, trạng thái **proposed-pending-stream-platform-review**.
DATA sở hữu nội dung; STREAM/PLATFORM cần ký nhận thật. Cấu hình:
[data-contract.json](../config/data-contract.json), schema máy đọc:
[JSON Schema 2020-12](../config/schemas/pageviews-v1.schema.json), validator/parser:
[processing/contracts.py](../processing/contracts.py).

## Event, provenance và identity

Event schema: `pageviews-event-v1`. Các trường bắt buộc:

| Trường | Quy tắc |
|---|---|
| `schema_version` | Chính xác `pageviews-event-v1`; từ chối version lạ |
| `event_id` | SHA-256 của compact UTF-8 JSON array `[source.filename, source.sha256, source.line_number]` |
| `event_time`, `event_end_time` | UTC ISO-8601 `YYYY-MM-DDTHH:00:00Z`; interval `[end-1h,end)` |
| `project`, `raw_project`, `access` | `en`/`vi`; mã raw theo whitelist PB-004; desktop/mobile-web khớp mapping |
| `page_title` | Token UTF-8 giữ nguyên; không decode/casefold/normalize lần hai |
| `views`, `content_size` | Integer không âm, tối đa `2^63-1`, không nhận bool/float |
| `source` | `filename`, `sha256` (64 hex thường), `line_number` vật lý bắt đầu từ 1 |

Raw input bốn trường cách nhau bằng một ASCII space; bỏ LF/CRLF cuối dòng.
Sai UTF-8, số âm/float/overflow, thiếu/thừa trường, placeholder title, separator
sai và duplicate `(hour,raw_project,title)` vào quarantine với file/line/reason.
Project hợp lệ nhưng ngoài policy được đếm **excluded**, riêng với rejected.
Không xóa/sửa raw. `content_size` là trường legacy, không dùng để báo dung lượng
nội dung hoặc network bytes; quan sát sample thực tế cho giá trị 0.

`source.sha256` là hash byte file **được lưu** (compressed bytes nếu `.gz`).
Không đưa run/snapshot/branch vào event identity. Cùng exact source xuất hiện
ở snapshot/run khác có cùng ID; repack/sửa byte/tên/line tạo identity mới.
Không tuyên bố semantic dedup xuyên các bản dump đã sửa. Mỗi source line giữ
số vật lý dù trước đó có dòng rejected/excluded. JSON canonical dùng
`ensure_ascii=False`, `separators=(",", ":")`, không newline.

`event_time` được tính từ filename cuối giờ; metadata manifest nếu có phải
khớp. Ví dụ `pageviews-20261001-000000.gz` là
`[2026-09-30T23:00:00Z,2026-10-01T00:00:00Z)`. Không dùng mtime/download time.
Quy ước nguồn:
[Wikimedia Pageviews](https://wikitech.wikimedia.org/wiki/Data_Platform/Data_Lake/Traffic/Pageviews).

## Replay envelope

Schema `pageviews-envelope-v1` có đúng các trường:

```json
{
  "envelope_version": "pageviews-envelope-v1",
  "snapshot_id": "pageviews-contract-fixture-v1",
  "run_id": "replay-001",
  "branch": "replay",
  "producer_sent_at_utc_ns": null,
  "event": {"...": "canonical event object defined above"}
}
```

Object event trong ví dụ là placeholder; [envelopes.json](../reports/pb007/envelopes.json)
chứa ví dụ đầy đủ được validator chấp nhận. IDs là path-safe ASCII, một thành
phần, tối đa 128 ký tự. Run mới dùng ID mới; restart/retry dùng cùng ID.
`producer_sent_at_utc_ns` là thời gian phát thực UTC ns để đo latency, tách khỏi
event time lịch sử. Null chỉ biểu thị chưa đo/offline, không thay bằng 0 hoặc
giờ lịch sử. Producer production phải ghi thời gian thật; clock uncertainty
theo [protocol](benchmark-protocol.md).

Kafka key tham chiếu: compact JSON `[project,page_title]`; desktop/mobile của
cùng page có cùng key. Event ID dành cho dedup, không dùng làm page partition
key. PB-503 dùng key/envelope này hoặc review version mới khi thay đổi.
Envelope không cho thêm field tùy ý; version mới cần schema/fixture tương ứng.

## Output contract và loader

Event-level output local là canonical event cộng `snapshot_id`, `run_id`,
`branch`; `validate_record` kiểm tra đủ field, và SQLite reference loader giữ
cả raw project/access/end time/source provenance. Hai bảng history/replay riêng;
key trong từng bảng `(run_id,event_id)`. Nạp lại cùng run không tăng count/sum.

Aggregate v1 hỗ trợ grain **hourly project all-access** duy nhất:
`schema_version=pageviews-hourly-v1`, `metric=hourly_project_views`,
`snapshot_id`, `run_id`, `branch`, `event_time`, `event_end_time`, `project`,
`access=all`, `views`, `source_event_count`, `status=finalized`.
Các key logic gồm `(snapshot_id,run_id,branch,event_time,project,metric,access)`.
Views cộng desktop+mobile đúng một lần, đếm source IDs riêng biệt. Không trộn
`all` với các subtotal access rồi SUM lại. [hourly.json](../reports/pb007/hourly.json)
là ví dụ hợp lệ. Page-level/top-K hoặc partial/update streaming output cần
contract mới/extension rõ ràng ở PB-301/PB-506, không lén đổi grain.

Local finite fixture có đủ input để final aggregate; production chỉ publish
`finalized` sau window/end-of-input protocol của PB-506 và completion marker.
Đổi schema/query yêu cầu run/checkpoint mới; không reuse state cũ. Snapshot/run
isolation và serving loader nằm trong PB-005/PB-105/PB-602.

## Versioning, kiểm chứng và ký nhận

Các version v1 là candidate đã có code và fixture, **không đồng nghĩa approved**.
Nếu đổi identity, time/project/title/grain thì tạo version/snapshot mới, không
sửa raw fixture đã publish hoặc diễn giải evidence cũ theo rule mới.
Artifacts `pb007-draft-v1` ở PB-002/PB-005/PB-006/PB-105 được giữ làm lịch sử;
active config và code đã chuyển sang v1, có evidence mới để đối chiếu.

```powershell
python -X utf8 scripts/verify_data_contract.py --workspace data/pb007-contract-001
python -X utf8 scripts/verify_pb005.py --workspace data/pb007-proof-001
python -X utf8 -m unittest discover -s tests -p "test_*.py" -v
```

Mỗi workspace phải mới. Validator kiểm tra ngữ nghĩa ngoài JSON Schema: hash
identity, UTC interval theo filename, mapping project/access và duplicate input.
STREAM review envelope/key/time/restart; PLATFORM review identity/path/loader;
DATA review scope/schema/fixture. Ghi username, ngày, link PR/comment review vào
config `reviews` sau khi có bằng chứng thật; xem [PB-007](../reports/pb007/evidence.md).
