# Kịch bản bảo vệ Wikipedia Attention Observatory — 10 phút

Phương án chính: **mở kết quả đã chạy của cả hai bài replay** ở gần cuối.
Không khởi động job mới trong 10 phút. Có thể phân vai: Sơn nói kiến trúc,
hạ tầng và benchmark; Dũng nói nguồn, batch và Attention; Phương nói
replay và checkpoint. Thứ tự dưới đây bám theo slide, cả nhóm chọn cách
chuyển lời phù hợp.

## Mở sẵn trước giờ bảo vệ

1. Slide ở trang đầu. Chuẩn bị phụ lục **Kafka lag khi đổi Spark worker**,
   **Đối soát lượt smoke** và **So sánh history và replay trên Superset**.
2. Dashboard pilot 2 giờ theo mục 1.0 của [hướng dẫn Windows](../huong-dan-demo-windows.txt).
   Nếu Superset không mở được, dùng ảnh dashboard hoặc slide; không chờ triển khai lại.
3. Mở sẵn hai tab Git Bash với kết quả dưới đây. Các lệnh **chỉ đọc** log,
   không khởi chạy replay và không cần cụm để đọc file đã lưu.

**Tab 1 — ba pha đổi worker:**

```bash
cd /g/BigData.Nhom_9.20261
EVID=reports/month-benchmark/worker-replay-2-1-2-repeat
grep '"mark": "start"' "$EVID/workers.jsonl"
grep -E '"(records|views|final_lag|drain_seconds_after_producer|parity|phase|lag_start|lag_end)":' "$EVID/result.json"
```

**Tab 2 — phục hồi batch 1:**

```bash
cd /g/BigData.Nhom_9.20261
SMOKE=data/platform-lab/evidence-smoke-1209-220159/classroom-replay/class-smoke-20261211-155154-591
grep -E '^WAO_(QUERY_START|INJECT_FAILURE) ' "$SMOKE/stream.log"
grep -E '^WAO_QUERY_START |Resuming at batch 1' "$SMOKE/drain.log" | cut -c1-180
grep -E '"(status|views|differences)"' "$SMOKE/hourly-compare.json"
```

Tab 2 dùng log local của lượt đã kiểm tra. Nếu không còn thư mục đó,
dùng slide **Đối soát lượt smoke**. Nếu thầy yêu cầu chạy live, có thể
kiểm cụm và chạy `bash scripts/demo-replay.sh prepare` trước giờ bảo vệ,
rồi chạy `bash scripts/demo-replay.sh run` khi được hỏi.

## Lời thoại theo slide

**0:00–0:20 — Mở đầu.** “Nhóm em xây dựng Wikipedia Attention
Observatory để xử lý lượt xem Wikipedia EN/VI và phát hiện khi một trang
đột ngột được quan tâm. Nhóm dùng cùng dữ liệu nguồn để phân tích lịch
sử và phát lại qua Kafka, sau đó đối soát hai nhánh.”

**0:20–1:00 — Bài toán và mục tiêu.** Chỉ vào hai dòng `Main_Page`.
“Dòng desktop có 10 lượt, dòng mobile có 5. `COUNT(*)` cho 2 dòng, còn
`SUM(views)` mới ra 15 lượt xem. Để biết 15 là cao hay thấp, nhóm phải so
với lịch sử của chính trang đó.”

**1:00–1:55 — Kiến trúc.** Chỉ MinIO rồi lần theo hai nhánh. “Downloader
tải dump theo giờ. History lấy một bộ file để xử lý theo lô; Replay phát
lại cùng bộ file qua Kafka để quan sát hệ thống khi dữ liệu đến dần. Hai
nhánh ghi kết quả riêng. Loader đưa kết quả đã chốt vào ClickHouse để
Superset truy vấn.”

**1:55–2:45 — MinIO.** “MinIO giữ file gốc và manifest có khung UTC,
danh sách file và SHA-256 để lần sau dùng lại đúng đầu vào. Tên file
00:00 UTC là mốc **cuối** của giờ 23:00 hôm trước. MinIO còn giữ các file
Parquet mà job đã publish và checkpoint replay. Kafka giữ log bản ghi
trên topic; ClickHouse giữ bảng phục vụ truy vấn.”

**2:45–3:35 — History.** Chỉ `Curated`, `Aggregate` và `Loader`.
“DATA phụ trách logic batch. Ở đường chạy cụm, driver parse và chuẩn
hóa, Spark executor ghi Parquet qua S3A, rồi PyArrow trên runner tổng
hợp theo giờ, ngày và trang. PLATFORM dựng Spark trên Kubernetes và
tích hợp loader. Curated để còn tính lại, aggregate để trả truy vấn lặp
nhanh hơn.”

**3:35–4:35 — Replay và mốc đối soát một giờ.** “Producer vẫn giữ giờ
sự kiện trong dump dù gửi qua Kafka hôm nay. Spark đọc các offset theo
lô nhỏ, khử lặp rồi cộng views theo giờ và edition. Khi đã xử lý đến offset
cuối, nhóm đối chiếu kết quả với History. Bài có dữ liệu đầy đủ xử lý
trọn một file giờ, 2.053.352 bản ghi EN/VI và 8.282.398 lượt xem khớp.”
Chỉ vào hai con số và nói rõ **một giờ là phạm vi dữ liệu nguồn**. Lượt
60× này gửi khoảng 363 giây; còn thời gian chuẩn bị và xử lý phần tồn.

**4:35–5:20 — Kubernetes.** Chỉ cột `NODE`. “Nhóm triển khai kind trên
một laptop. Kubernetes worker node chạy các pod. Spark worker là pod cung
cấp tài nguyên cho executor. Thêm pod ở bài này vẫn dùng CPU, RAM và I/O
của cùng máy. PVC giúp giữ dữ liệu giữa các lần khởi động lại pod.”

**5:20–6:40 — Hai phép đo hiệu năng.** Nói từng cột, không đọc toàn bảng.

- **ClickHouse:** “Cùng câu hỏi tổng views theo giờ và edition trên 3 giờ,
  bảng chi tiết phải đọc khoảng 6,17 triệu dòng, bảng tổng hợp đọc 6 dòng.
  Kết quả giống nhau; trung vị giảm từ 197,49 xuống 5,19 ms. Thời gian đo
  chỉ tính truy vấn sau khi nạp dữ liệu.”
- **Spark Batch:** “Nhóm giữ nguyên một job đếm dòng và cộng views trên
  Parquet của 6 giờ. Nhóm đổi số worker **giữa các lần chạy**, lấy trung vị
  5 lần. Một worker mất 2,346 giây; hai worker 1,994 giây; bốn worker
  2,063 giây. Hai worker nhanh nhất trong phép đo này, khoảng 1,18 lần so
  với một worker. Số liệu trên một máy chưa cho biết hiệu năng qua nhiều máy.”

**6:40–7:50 — Ca Attention và đầu ra.** “Sebastian Croft có 132.428 lượt
xem lúc 19:00 UTC ngày 01/10, trong khi nền 168 giờ trước khoảng 101 lượt
mỗi giờ. Điểm chuẩn hóa khoảng 1.340. Trang có 5 đợt, dài nhất 13 giờ,
nên xếp nhóm lặp lại. Giờ có file đầy đủ mà không có trang tính 0, còn
thiếu file thì chưa đủ nền.” Nếu dashboard 2 giờ đã mở, chỉ mốc UTC,
EN/VI và **16.023.077 lượt xem** trong khoảng 20 giây. 30 ngày là nguồn
cho ca Attention, tổng hợp lịch sử bằng ClickHouse Local.

**7:50–9:30 — Hai demo bằng kết quả đã chạy.**

1. **Đổi worker (khoảng 55 giây).** Chỉ ba dòng `phase` cùng `app_id`.
   “Em giảm 2 xuống 1 rồi tăng lại 2 worker trong cùng ứng dụng, giữ topic
   và cấu hình phát. Khi còn một worker, số bản ghi Kafka nhận mà Spark
   chưa commit tăng từ **36.155 lên 71.942**. Lúc worker thứ hai quay lại,
   lag vẫn tăng trong đoạn ngắn. Sau khi producer ngừng gửi, Spark xử lý
   hết phần tồn sau khoảng **142 giây**. Cuối lượt, đủ **513.339 bản ghi** và
   kết quả khớp History **2.144.915 lượt xem**.”
2. **Checkpoint (khoảng 45 giây).** Chỉ `WAO_INJECT_FAILURE`, hai dòng
   `WAO_QUERY_START`, `Resuming at batch 1` và `MATCH`. “Nhóm dừng driver
   sau khi ghi kết quả tạm nhưng trước commit. Spark khởi động lại với
   query ID cũ và phiên thực thi mới. Batch 1 chạy lại; tệp tạm đã có được
   đối chiếu, nên kết quả chỉ tính một lần. Mẫu nhỏ có 12 bản ghi đầu vào
   và 13 lượt xem ở mỗi nhánh để dễ theo dõi từng bước.” Có phép thử phục
   hồi riêng trên mẫu **513.339 bản ghi** trong báo cáo.

**9:30–10:00 — Kết luận.** “Nhóm đã triển khai đường đi từ dump tới
dashboard, kiểm tra replay khớp batch, đo tác động của tổng hợp sẵn và thử
phục hồi. Các phép đo chạy trên một máy vật lý. Repo lưu manifest và log
của từng phép thử để đối chiếu và tái lập.”

## Hỏi đáp nhanh

- **Chỉ replay một giờ à?** Lượt hoàn tất lớn nhất có bằng chứng dùng trọn
  một file giờ, 2.053.352 bản ghi EN/VI. Bài đổi worker và bài phục hồi lớn
  dùng mẫu 513.339 bản ghi trích từ chính file giờ đó. Hai giờ là dashboard
  batch, còn 30 ngày là History; chưa có bằng chứng replay đủ 2 giờ hay 30 ngày.
- **Vì sao thêm lại worker mà lag chưa giảm?** Spark commit theo micro-batch.
  Producer vẫn gửi và trong cửa sổ đo ngắn có thể chưa thấy commit mới.
  Dùng `final_lag: 0` để nói hết tồn cuối lượt, và dùng benchmark 1/2/4
  với đầu vào cố định để nói về speedup.
- **Bài layout và replay-rate ở đâu?** Phụ lục có so layout Parquet theo
  ngày/edition với ngày/giờ/edition và ba factor 15×, 30×, 60×. Mở đúng bảng
  khi được hỏi. [Bằng chứng và cách đọc](../../reports/month-benchmark/README.md).
