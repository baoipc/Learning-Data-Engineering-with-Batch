# Kiến trúc hệ thống

## Sơ đồ tổng quan

```mermaid
flowchart LR
    subgraph Ingestion
        P1[Producer: clickstream_producer.py]
        P2[Producer: late_event_producer.py]
    end

    subgraph Kafka Cluster
        K[(Kafka Broker\nKRaft mode)]
        SR[Schema Registry]
    end

    subgraph Processing
        S1[Spark Structured Streaming\nwindow_comparison_job.py]
    end

    subgraph Observability
        KE[Kafka Exporter]
        PR[Prometheus]
        GF[Grafana Dashboard]
    end

    subgraph Consumers
        C1[consumer_group_demo.py\ninstance A]
        C2[consumer_group_demo.py\ninstance B]
    end

    P1 -->|JSON events| K
    P2 -->|late events| K
    K <-->|schema lookup| SR
    K --> S1
    K --> C1
    K --> C2
    K --> KE --> PR --> GF
    S1 -->|aggregated results| CSV[(CSV output)]

    subgraph "Sink + Serving (Bước 11-13)"
        SINK[sink/load_results_to_db.py]
        DB[(SQLite\npipeline_results.db)]
        API[api/main.py\nFastAPI REST]
        ML[ml/anomaly_detector.py\nz-score + IsolationForest]
        RPT[scripts/generate_report.py]
    end

    CSV --> SINK --> DB
    CSV -->|event_count series| ML -->|anomalies.csv| SINK
    DB --> API
    DB --> RPT -->|REPORT.md| OUT[(Báo cáo tổng hợp)]
```

## Luồng dữ liệu

1. **Producer** sinh sự kiện clickstream giả lập, gửi JSON vào Kafka topic
   `clickstream-events` (3 partition).
2. **Kafka** lưu trữ tạm thời, phân phối theo partition (round-robin hoặc
   theo key, xem ADR-0003).
3. **Spark Structured Streaming** đọc liên tục từ Kafka, tổng hợp theo
   window thời gian, ghi kết quả ra console + CSV.
4. **Schema Registry** quản lý schema Avro cho các topic dùng Avro
   serialization, đảm bảo compatibility khi schema thay đổi.
5. **Kafka Exporter** đọc offset/consumer group lag từ Kafka, expose dạng
   Prometheus metric.
6. **Prometheus** scrape metric định kỳ, lưu trữ theo thời gian, đánh giá
   alert rule.
7. **Grafana** đọc từ Prometheus, hiển thị dashboard trực quan.

## Quyết định kiến trúc quan trọng

Xem chi tiết lý do đằng sau từng quyết định trong thư mục [`adr/`](./adr/):

- [ADR-0001](./adr/0001-kraft-vs-zookeeper.md): Dùng KRaft thay vì Zookeeper
- [ADR-0002](./adr/0002-single-broker-tradeoff.md): Single broker cho môi
  trường demo, đánh đổi so với cluster nhiều node
- [ADR-0003](./adr/0003-partition-key-strategy.md): Chiến lược chọn
  partition key

## Giới hạn hiện tại (được ghi nhận có chủ đích, không phải thiếu sót)

| Giới hạn | Lý do | Hướng khắc phục cho production thật |
|---|---|---|
| ~~1 Kafka broker~~ | ~~Giảm tải tài nguyên cho máy demo cá nhân~~ | ✅ **Đã giải quyết**: xem `docker-compose.ha.yml` (3-broker, replication factor 3) + `docs/adr/0004-multi-broker-ha-upgrade.md`. Dùng song song, không thay thế bản 1-broker (bản 1-broker vẫn dùng cho học hằng ngày, bản 3-broker dùng riêng để test HA ở Bước 9.3). |
| Không có SASL/SSL | Đơn giản hoá cho môi trường dev local | Bật `SASL_SSL` + mTLS khi deploy ngoài mạng nội bộ tin cậy |
| Không có Alertmanager | Alert chỉ hiển thị trong Prometheus UI, chưa gửi notification | Thêm Alertmanager + tích hợp Slack/Email webhook |
| Producer/consumer chạy tay qua terminal | Đơn giản cho việc demo/học tập | Đóng gói thành systemd service hoặc Kubernetes Deployment |
