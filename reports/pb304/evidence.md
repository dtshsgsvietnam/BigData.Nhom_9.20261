# PB-304 — Long-tail, mẫu ngày/tuần và so ngôn ngữ (Evidence)

- **Trạng thái:** Đã triển khai module phân tích và bộ truy vấn SQL bàn giao cho PLATFORM PB-605; đã chạy thành công trên **2 giờ Wikimedia thật (`2,222,580` trang EN, `26,540` trang VI)** lẫn snapshot 192h.
- **Code:** `processing/analytics.py`, SQL views `serving/queries/analytics_views.sql`.
- **Artifacts:** `reports/pb304/result.json` (192h), `reports/pb304/real-2h-result.json` (real Wikimedia 2h).

## Lệnh chạy từ repo root

```powershell
python -X utf8 -m processing.analytics --aggregate-dir data/real-2h-store/wao/outputs/history/wao-wikimedia-2h-sample-v1/agg-real-2h-001 --quality-report data/pb209-real-2h.json --out data/pb304-real-2h.json
```

## Kết quả nổi bật trên 2 giờ Wikimedia thật (`reports/pb304/real-2h-result.json`)
- **Long-tail EN (`2,222,580` trang, `15,963,434` views):** `Gini = 0.7668`, Top 1% chiếm `39.38%` tổng views, Top 20% chiếm `81.84%`; có `1,114,590` trang chỉ 1 view.
- **Long-tail VI (`26,540` trang, `59,643` views):** `Gini = 0.4813`, Top 1% chiếm `20.35%` tổng views, Top 20% chiếm `58.55%`; có `17,739` trang chỉ 1 view.
- **Mobile vs Desktop:** EN `70.57%` mobile-web / `29.43%` desktop; VI `69.85%` mobile-web / `30.15%` desktop; tỷ lệ views EN/VI = `267.65×`.
- **Caveats tự động:** Báo cáo ghi rõ mới quan sát `2/24` giờ diurnal và `2/168` giờ weekly nên chưa suy rộng chu kỳ ngày/tuần, và không tự nối trang EN/VI khi chưa có mapping Wikidata QID.
