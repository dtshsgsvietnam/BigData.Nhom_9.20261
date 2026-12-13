# Demo replay trên Windows: 2 → 1 → 2 Spark worker

Dùng bài này để trình bày Kafka lag khi thay số Spark worker giữa một lượt
replay. Bài `scripts/demo-replay.sh` là thí nghiệm khác: dừng driver trước
khi commit một micro-batch và phục hồi từ checkpoint.

## Chạy trên máy đã chuẩn bị dữ liệu

Bật Docker Desktop và cụm `kind-wao-platform`. Bài dùng namespace
`wao-month-benchmark`, snapshot `month-rate-quarterhour` và History
`hist-month-rate-sample` đã chạy. Cần file `data/platform-lab/kind/kubeconfig`,
file `data/platform-lab/.env` của cụm và Kafka connector đã lưu trong PVC
runner ở `/workspace/bench-kafka-jars`. Các file và trạng thái này không đi
kèm bản clone. Không chạy song song job Spark khác trong namespace benchmark.

Trong PowerShell:

```powershell
Set-Location 'G:\BigData.Nhom_9.20261'
kubectl --kubeconfig data/platform-lab/kind/kubeconfig get nodes
python scripts/demo-worker-replay.py
```

Hoặc trong Git Bash:

```bash
cd /g/BigData.Nhom_9.20261
python scripts/demo-worker-replay.py
```

Khi chưa đến `PHASE 2-initial`, dòng `WAIT` cho biết đã sẵn sàng bao nhiêu
worker và Kafka đã nhận bao nhiêu bản ghi. Script chờ tối đa 420 giây để
bắt đầu pha đầu; thời gian đo chỉ bắt đầu sau khi đã có dữ liệu và đủ
worker. Nếu thấy cả hai worker sẵn sàng nhưng `Kafka received 0`, còn đang
chờ producer. Nếu hết giờ, xem `terminal.log` trước khi tăng
`--startup-timeout`. Một lượt bị timeout ở máy Windows vẫn có thể đang
chạy trong pod; hãy đợi lượt đó kết thúc trước khi gọi lại. Mỗi lần gọi
lại lệnh sẽ dùng một topic mới.

Mỗi lượt tạo topic và checkpoint riêng, tự chạy ba chặng và đưa deployment
về hai worker khi kết thúc. Không cần tải lại 30 ngày. Mẫu có 513.339 bản
ghi Wikimedia EN/VI và 2.144.915 lượt xem. Factor `30x` giữ nguyên suốt một
lượt; producer đặt lịch gửi toàn bộ mẫu trong khoảng 120 giây sau khi đọc
và kiểm tra dữ liệu. Hai lượt gần nhất mất khoảng 2,5–4 phút chỉ để đọc và
kiểm tra đầu vào. Muốn trình bày trực tiếp thì khởi động trước vài phút;
nếu đến phần demo vẫn chỉ thấy `WAIT`, dùng bảng kết quả đã lưu và demo
smoke để vừa thời lượng.
Lệnh trên giữ đối chiếu tổng hợp theo giờ; phép so Top 20 chạy trong bài
benchmark đầy đủ, ngoài phần demo trực tiếp.

## Chỉ vào đâu khi nói

1. **`PHASE 2-initial`**: hai worker của cùng ứng dụng Spark đang có executor.
   Đọc `Kafka in` và `Spark commit` để lấy mốc ban đầu.
2. **`SCALE 2 -> 1`, rồi `PHASE 1-worker`**: giảm số worker của deployment.
   Kafka producer vẫn dùng cùng cấu hình và topic, ứng dụng Spark tiếp tục
   chạy. Chỉ vào `lag` để xem số bản ghi broker đã nhận mà Spark chưa commit.
3. **`SCALE 1 -> 2`, rồi `PHASE 2-restored`**: worker mới tham gia. Chỉ vào
   Kafka lag và tốc độ commit. Spark commit theo micro-batch nên các mẫu
   ngắn có thể nhảy mạnh hoặc bằng 0. Dùng bảng JSON cuối để so trung bình.
4. **`parity: MATCH` và `final_lag: 0`**: hết tồn đọng và tổng hợp giờ theo
   EN/VI khớp với History. Đây là bài thay worker trên cùng một máy vật lý;
   không phải bài đo công suất tối đa của Kafka.

Log, mẫu lag, số worker và bảng `result.json` được lưu ở đường dẫn in sau
`EVIDENCE` (`data/platform-lab/classroom-workers/<run>`). Bảng chỉ đo các
khoảng đã quan sát đúng số worker có executor và producer còn gửi. Khi
so pha, đọc `broker_records_per_s` để kiểm tra tốc độ vào thực tế gần nhau.
Xem [số liệu đã chạy](../reports/month-benchmark/README.md#thay-spark-worker-trong-lúc-replay-2--1--2).

## Phương án dự phòng khi bảo vệ

Chuẩn bị lượt smoke trước giờ trình bày trong Git Bash. Tới phần demo chạy
dòng `run`; chuẩn bị lại trước mỗi lần chạy mới.

```bash
bash scripts/demo-replay.sh prepare
bash scripts/demo-replay.sh run
```

Chọn smoke làm demo live. Lượt lặp 2 → 1 → 2 ngày 12/12 mất khoảng 4 phút
46 giây để đọc và kiểm tra đầu vào, hơn 5 phút gửi dữ liệu và 142 giây để
lag về 0 sau khi gửi xong. Khi chiếu số liệu đã lưu, chỉ vào pha còn một
worker: lag từ 36.155 lên 71.942 bản ghi. Kết quả cuối vẫn khớp History
với 2.144.915 views.
Xem [lời thoại và thứ tự demo](bao-ve/kich-ban-bao-ve.md).
