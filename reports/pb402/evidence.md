# PB-402 — Attention score và rapid-growth query (Evidence)

- **Trạng thái:** Đã triển khai công thức có phiên bản `attention-zscore-v1`, schema `pageviews-attention-v1` và truy vấn rapid-growth ổn định.
- **Code:** `processing/attention.py`, SQL serving template `serving/queries/analytics_views.sql`.
- **Artifact:** `reports/pb402/result.json`.

## Tham số công bố (`metric_version = "attention-zscore-v1"`)
- `epsilon = 1.0`, `min_views = 50`, `z_threshold = 3.0`, `min_history_hours = 168`.
- `effective_std = max(baseline_std, epsilon)`; `z_score = (views - baseline_mean) / effective_std`; `growth_ratio = (views + epsilon) / (baseline_mean + epsilon)`.
- Tie-break rapid growth: `z_score DESC, views DESC, page_title ASC`.

## Kết quả kiểm chứng
- Fixture tính tay (`Const`: mean=10, std=0, epsilon=2, views=60 → `z_score=25.0`, `is_burst=true`) khớp chính xác 100%.
- Trên snapshot 192h, rapid-growth xếp hạng chính xác các trang tăng đột biến và bỏ qua hoàn toàn các dòng `cold_start`.
- Review còn chờ: PLATFORM PB-605 xác nhận schema `attention_scores.parquet` cho serving.
