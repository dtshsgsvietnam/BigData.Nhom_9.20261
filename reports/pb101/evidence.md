# PB-101 — Sample dump, checksum và expected results

Ngày thực hiện: **30/11/2026**. [Khảo sát](../../docs/dump-survey.md),
[survey gốc](survey.json), [HTTP headers](http-headers.txt).

Đã tải một gzip 36.784.758 byte, đọc 4.237.408 dòng đến EOF, CRC hợp lệ.
SHA-256 `9b1b44b97dc8891e0ad8dde5ff0eb37f470d7a155abfe22eaf3048d564ae063e`.
Checksum local không phải xác thực chữ ký upstream. File lớn giữ trong data/;
[excerpt nhỏ](../../tests/fixtures/wikimedia-observed/excerpt.txt) và
[provenance](../../tests/fixtures/wikimedia-observed/provenance.json) được commit.

Expected tính tay của 12 dòng observed = **13 views**; giữ ba dòng cho mỗi mã
en/en.m/vi/vi.m. [Fixture tổng hợp](../../tests/fixtures/pageviews-v1/manifest.json)
thêm malformed/excluded/duplicate và nửa đêm, expected 14 accepted, 9 rejected,
4 excluded, **73 views**. Hai loại fixture được ghi rõ nguồn gốc khác nhau.

Lệnh đã chạy:

```powershell
python -X utf8 scripts/survey_pageviews.py --source data/pb101-survey/pageviews-20261001-000000.gz --out data/pb101-survey-result
python -X utf8 scripts/survey_pageviews.py --validate-excerpt tests/fixtures/wikimedia-observed
python -X utf8 scripts/verify_data_contract.py --workspace data/pb007-contract-002
```

Kết quả offline: [verification.json](verification.json).

- [x] File mẫu thật, source/excerpt checksum và physical line mapping.
- [x] Expected SUM/views và per-code totals tính tay, parser đối chiếu.
- [x] en/vi/mobile, malformed/duplicate/off-scope, UTC hour/day boundaries.
- [x] Có lệnh tái lập offline và online, giữ raw nguyên vẹn.
- [ ] DATA/STREAM review số liệu/time/project/title cùng PLATFORM.
- [ ] Một thành viên khác review, đính kèm PR/commit.

Không tự đánh dấu Done hoặc dùng fixture lỗi tổng hợp làm bằng chứng rằng dump
thật có các lỗi đó. Survey ghi zero malformed theo bộ kiểm tra cấu trúc riêng;
không tuyên bố đã chạy toàn bộ shared event validator trên 4,2 triệu dòng.
