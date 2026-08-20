# Báo cáo tổng hợp Streaming Pipeline

_Sinh tự động lúc 2026-08-19T16:05:40.944347+00:00_

## 1. So sánh window type (tumbling / sliding / session)

| window_type | so_window | event_count_tb | min | max |
|---|---|---|---|---|
| session | 890 | 3.7 | 1 | 18 |
| sliding | 2 | 21.0 | 21 | 21 |
| tumbling | 77 | 1610.8 | 12 | 2726 |


## 2. JSON vs Avro

| recorded_at | sample_size | json_avg_size_bytes | avro_avg_size_bytes | size_reduction_pct | json_avg_serialize_us | avro_avg_serialize_us | json_avg_deserialize_us | avro_avg_deserialize_us |
|---|---|---|---|---|---|---|---|---|
| 2026-08-19T14:27:07.950329+00:00 | 5000 | 340.1 | 215.9 | 36.5 | 18.22 | 33.87 | 16.28 | 17.7 |


→ Avro nhỏ hơn JSON khoảng **36.5%** trên tập mẫu 5000 bản ghi (lần đo gần nhất).


## 3. Anomaly detection (ML)

Tổng 77 window, phát hiện 4 anomaly:


| period_start | period_end | event_count | flagged_by |
|---|---|---|---|
| 2026-08-19 20:57:00 | 2026-08-19 20:58:00 | 2612 | isoforest |
| 2026-08-19 21:00:00 | 2026-08-19 21:01:00 | 395 | isoforest |
| 2026-08-19 20:57:00 | 2026-08-19 20:58:00 | 2726 | isoforest |
| 2026-08-19 20:58:00 | 2026-08-19 20:59:00 | 2634 | isoforest |


## 4. Throughput producer

| mode | throughput_tb_msg_s | so_lan_do |
|---|---|---|
| no-key | 40.5 | 1336 |
| with-key | 142.8 | 11 |
