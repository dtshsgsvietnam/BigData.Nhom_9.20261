# PB-101 — Khảo sát dump và fixture

## Mẫu quan sát thật

Ngày 30/11/2026 đã tải đầy đủ
[pageviews-20261001-000000.gz](https://dumps.wikimedia.org/other/pageviews/2026/2026-10/pageviews-20261001-000000.gz)
bằng curl có TLS verification của Windows. File ở `data/pb101-survey/`, không
commit 35 MB raw. Survey đọc đến EOF và xác minh gzip trailer/CRC thành công.
SHA-256 được tính local, không phải chữ ký/upstream checksum đã đối chiếu.

| Chỉ số | Quan sát |
|---|---|
| Byte nén | 36.784.758 |
| Tổng dòng | 4.237.408 |
| Số trường | Cả 4.237.408 dòng đều có bốn trường |
| Sai cấu trúc/số khi survey | 0; không đồng nghĩa đã validate mọi title bằng contract |
| `en` / `en.m` records | 874.747 / 1.058.164 |
| `vi` / `vi.m` records | 3.767 / 9.869 |
| SUM views `en` / `en.m` | 2.340.452 / 5.461.418 |
| SUM views `vi` / `vi.m` | 5.077 / 17.443 |

Full-file checksum và line numbers nằm trong [survey.json](../reports/pb101/survey.json).
12 dòng được trích nguyên văn (ba dòng mỗi mã), giữ checksum excerpt và
source physical line. `expected.json` tính tay:
`(1+1+2)+(1+1+1)+(1+1+1)+(1+1+1)=13`.
Excerpt là **derived sample**, không phải một giờ dump hoàn chỉnh; event identity
của nó dùng filename/hash/line của file gốc trong provenance, không giả rằng
line 1 excerpt là line 1 dump.

## Fixture biên tổng hợp

[pageviews-v1](../tests/fixtures/pageviews-v1/manifest.json) có hai giờ đầu vào
qua biên tháng/ngày; payload tổng hợp để chủ động thử dữ liệu lỗi.

| Filename label UTC | Khoảng event time | Valid / rejected / excluded | SUM views hợp lệ |
|---|---|---|---|
| 01/10 00:00 | `[30/09 23:00,01/10 00:00)` | 7 / 5 / 2 | 32 |
| 01/10 01:00 | `[01/10 00:00,01/10 01:00)` | 7 / 4 / 2 | 41 |
| Tổng | Hai giờ | 14 / 9 / 4 | 73 |

Tính tay theo raw code: `en=17+17=34`, `en.m=5+6=11`, `vi=7+14=21`,
`vi.m=3+4=7`. Tổng 73. Bốn hourly/project all-access rows lần lượt
22, 10, 23, 18. Expected line numbers ghi trong
[expected.json](../tests/fixtures/pageviews-v1/expected.json), không tự lấy kết
quả parser để làm oracle. Test thêm year rollover, leap day và invalid UTF-8.

Các case có chủ đích: `.mw`/`.zero`/commons/ngoài ngôn ngữ; số âm, không phải
integer, overflow, thiếu/thừa trường, blank line, title `-`, duplicate key;
Unicode và percent literal không bị decode lần hai. Rejected tách riêng
excluded; cả hai đều giữ source file/physical line/reason.

## Lệnh tái lập

Offline, dùng fixture nhỏ đã commit:

```powershell
python -X utf8 scripts/survey_pageviews.py --validate-excerpt tests/fixtures/wikimedia-observed
python -X utf8 scripts/verify_data_contract.py --workspace data/pb007-contract-001
```

Nếu cần tải lại file lớn, chạy từ root repo; không dùng `--insecure`:

```powershell
curl.exe --fail --location --max-time 600 --output data/pageviews-20261001-000000.gz https://dumps.wikimedia.org/other/pageviews/2026/2026-10/pageviews-20261001-000000.gz
python -X utf8 scripts/survey_pageviews.py --source data/pageviews-20261001-000000.gz --out data/pb101-new-survey
```

Đường dẫn `--out` phải mới. Lần gốc có resume download sau timeout và scan
toàn bộ gzip sau khi hoàn tất; không chấp nhận partial gzip làm source.
Kiểm tra checksum bản tải lại với survey đã lưu; nếu nguồn đổi, ghi bản survey
mới thay vì sửa provenance cũ. Fixtures synthetic và observed không trộn thành
một raw snapshot production. Nguồn format/giờ/domain:
[Wikimedia Pageviews](https://wikitech.wikimedia.org/wiki/Data_Platform/Data_Lake/Traffic/Pageviews),
dataset licensing: [Wikimedia dumps readme](https://dumps.wikimedia.org/other/pageviews/readme.html).

Checklist review và bằng chứng: [PB-101](../reports/pb101/evidence.md).
