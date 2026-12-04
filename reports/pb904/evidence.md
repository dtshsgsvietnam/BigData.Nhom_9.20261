# PB-904 — Final Technical Report (Evidence & Editorial Status)

- **Trạng thái:** Đã biên tập khung báo cáo kỹ thuật đầy đủ và điền toàn bộ phần DATA sở hữu kèm chỗ trống ghi rõ nguồn cần bổ sung từ STREAM và PLATFORM.
- **Artifact chính:** `docs/final-report-draft.md`.

## Phần đã hoàn thiện (DATA)
- Mục 1: Phạm vi UTC v1 & Data Contract (PB-004, PB-101, PB-007).
- Mục 3: Ingestion, Manifest & Capacity Projections (PB-102, PB-103, PB-106, PB-108).
- Mục 4: Curated Parquet, Data Quality/Coverage, Batch Aggregates, Long-tail/Diurnal/EN-VI Analytics, Attention Baseline/Score/Burst Classification (PB-206, PB-209, PB-301, PB-304, PB-401, PB-402, PB-405).
- Mục 5.1: Benchmark A/B Parquet Layouts local (PB-207, PB-702).

## Phần còn chờ để chốt bản cuối
- **DATA (sau khi có PB-202/PB-203):** Historical burst cases thật trên snapshot Wikimedia đóng băng PB-109 và số đo Spark PB-702.
- **STREAM:** Mục 5.2 đối chiếu batch–stream (**PB-507**) và Mục 5.3 replay-rate (**PB-707**) + recovery semantics (**PB-806**).
- **PLATFORM:** Mục 2 triển khai hạ tầng thực tế (**PB-901**) và Mục 5.3 ClickHouse query benchmark (**PB-701**), Spark scale-out (**PB-703**), dashboard (**PB-605**) và bảng tổng hợp thí nghiệm (**PB-903**).
- **Review cuối:** Cả 3 vai trò DATA / STREAM / PLATFORM kiểm tra số liệu, giới hạn và ký nhận.
