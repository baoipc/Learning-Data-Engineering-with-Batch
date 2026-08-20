"""
window_comparison_job.py
=========================
Spark Structured Streaming job doc clickstream events tu Kafka va tong hop
(dem so event) theo THOI GIAN, ho tro 3 loai window de so sanh (Buoc 5):

  - tumbling : khung co dinh, KHONG chong lan        (vd: moi 1 phut)
  - sliding  : khung co DO RONG va BUOC TRUOT rieng   (vd: rong 2 phut, truot moi 1 phut)
  - session  : khung DONG theo tung user, ket thuc khi user ngung hoat dong

Ca 3 deu dung WATERMARKING de xu ly late data.

MOI KET QUA (moi batch) DUOC GHI RA:
  1. Console (nhu cu, de xem truc tiep luc dang chay)
  2. FILE CSV (MOI) -- ghi noi tiep (append), khong bi mat/troi nhu console.
     Duong dan mac dinh: output/{window_type}_results.csv
     Co the doi bang --output-csv <duong_dan>

FILE CSV co cac cot:
  recorded_at   : thoi gian THUC (dong ho may) luc Spark ghi dong nay
                  -> dung de tinh DO TRE: recorded_at - period_end
  batch_id      : so thu tu batch cua Spark (tang dan)
  window_type   : tumbling / sliding / session
  group_key     : user_id (chi co gia tri voi session), rong voi tumbling/sliding
  period_start  : thoi gian bat dau window/session (theo event_time)
  period_end    : thoi gian ket thuc window/session (theo event_time)
  event_count   : so event da dem duoc trong khung do TAI THOI DIEM ghi dong nay
                  (con so nay co the tang dan qua nhieu dong neu window
                   chua dong -- dong CUOI CUNG cho 1 (period_start, period_end)
                   la con so chinh xac cuoi cung)

CACH CHAY (bat buoc dung spark-submit):

  spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 \\
    window_comparison_job.py --topic clickstream-events \\
    --window-type tumbling --window-size "1 minute" --watermark "30 seconds"

  spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 \\
    window_comparison_job.py --topic clickstream-events \\
    --window-type sliding --window-size "2 minutes" --slide-interval "1 minute" \\
    --watermark "30 seconds"

  spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 \\
    window_comparison_job.py --topic clickstream-events \\
    --window-type session --session-gap "30 seconds" --watermark "30 seconds"

SAU KHI CHAY XONG (Ctrl+C de dung), mo file CSV de xem toan bo lich su:
  cat output/tumbling_results.csv
  hoac mo bang LibreOffice Calc / Excel de xem dang bang.

Gui file CSV nay lai cho Claude o lan chat sau se giup viet report nhanh
va chinh xac hon nhieu so voi copy tay tu console.

LUU Y VE OUTPUT MODE:
  - tumbling / sliding: dung "update" -- moi batch in ra cac window da co
    thay doi (moi hoac tang them event_count), ke ca truoc khi window dong hoan toan.
  - session: BAT BUOC dung "append" -- Spark KHONG ho tro "update" cho
    session window tren streaming DataFrame (se bao AnalysisException).
    Voi "append", 1 session chi duoc ghi ra SAU KHI watermark xac nhan no
    da dong (tuc la sau khi khong con event moi nao co the thuoc session do
    nua) -- vi vay se co do tre hien thi bang khoang watermark, va event_count
    khi in ra la con so CUOI CUNG (khong tang dan qua nhieu dong nhu update).
"""

import argparse
import csv
import os
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, window, session_window, count, to_timestamp, lit,
)
from pyspark.sql.types import StructType, StructField, StringType


def build_schema() -> StructType:
    """Schema JSON khop voi event do clickstream_producer.py sinh ra."""
    return StructType([
        StructField("event_id", StringType()),
        StructField("user_id", StringType()),
        StructField("event_type", StringType()),
        StructField("page", StringType()),
        StructField("ip_address", StringType()),
        StructField("user_agent", StringType()),
        StructField("event_time", StringType()),
        StructField("session_id", StringType()),
    ])


def build_parsed_stream(spark, args, schema):
    raw = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", args.bootstrap_servers)
        .option("subscribe", args.topic)
        .option("startingOffsets", "latest")
        .load()
    )

    parsed = (
        raw.selectExpr("CAST(value AS STRING) as json_str")
        .select(from_json(col("json_str"), schema).alias("data"))
        .select("data.*")
        .withColumn("event_time", to_timestamp(col("event_time")))
    )
    return parsed


def build_windowed_aggregation(parsed_stream, args):
    """Ap watermark roi tong hop. Luon tra ve schema THONG NHAT:
    group_key, period_start, period_end, event_count
    -> de ghi CSV chung 1 dinh dang cho ca 3 loai window, de so sanh."""
    watermarked = parsed_stream.withWatermark("event_time", args.watermark)

    if args.window_type == "tumbling":
        result = (
            watermarked
            .groupBy(window(col("event_time"), args.window_size))
            .agg(count("*").alias("event_count"))
            .select(
                lit(None).cast(StringType()).alias("group_key"),
                col("window.start").alias("period_start"),
                col("window.end").alias("period_end"),
                col("event_count"),
            )
        )

    elif args.window_type == "sliding":
        result = (
            watermarked
            .groupBy(window(col("event_time"), args.window_size, args.slide_interval))
            .agg(count("*").alias("event_count"))
            .select(
                lit(None).cast(StringType()).alias("group_key"),
                col("window.start").alias("period_start"),
                col("window.end").alias("period_end"),
                col("event_count"),
            )
        )

    elif args.window_type == "session":
        result = (
            watermarked
            .groupBy(col("user_id"), session_window(col("event_time"), args.session_gap))
            .agg(count("*").alias("event_count"))
            .select(
                col("user_id").alias("group_key"),
                col("session_window.start").alias("period_start"),
                col("session_window.end").alias("period_end"),
                col("event_count"),
            )
        )
    else:
        raise ValueError(f"window-type khong hop le: {args.window_type}")

    return result


def make_csv_writer(csv_path: str, window_type: str):
    """Tra ve ham foreachBatch se duoc Spark goi moi khi co batch moi.
    Ham nay ghi (append) tung dong ra file CSV, tu tao header neu file chua co."""

    os.makedirs(os.path.dirname(csv_path) or ".", exist_ok=True)
    file_is_new = not os.path.exists(csv_path)

    def write_batch(batch_df, batch_id):
        rows = batch_df.collect()  # batch da duoc GROUP BY nen rat nho, an toan de collect
        if not rows:
            return

        recorded_at = datetime.now(timezone.utc).isoformat()

        nonlocal file_is_new
        with open(csv_path, mode="a", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            if file_is_new:
                writer.writerow([
                    "recorded_at", "batch_id", "window_type",
                    "group_key", "period_start", "period_end", "event_count",
                ])
                file_is_new = False

            for row in rows:
                writer.writerow([
                    recorded_at,
                    batch_id,
                    window_type,
                    row["group_key"] if row["group_key"] is not None else "",
                    row["period_start"],
                    row["period_end"],
                    row["event_count"],
                ])

        print(f">> [CSV] Da ghi {len(rows)} dong vao {csv_path} (batch {batch_id})")

    return write_batch


def main(args):
    spark = (
        SparkSession.builder
        .appName(f"window-comparison-{args.window_type}")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    schema = build_schema()
    parsed = build_parsed_stream(spark, args, schema)
    result = build_windowed_aggregation(parsed, args)

    csv_path = args.output_csv or f"output/{args.window_type}_results.csv"

    # Session window CHI ho tro "append" hoac "complete" -- KHONG ho tro "update".
    # tumbling/sliding van dung "update" nhu cu de thay ket qua cap nhat lien tuc.
    output_mode = "append" if args.window_type == "session" else "update"

    print(f">> Bat dau chay window-type={args.window_type} | "
          f"watermark={args.watermark} | topic={args.topic} | output_mode={output_mode}")
    print(f">> Ket qua se in ra console MOI 5 giay, DONG THOI ghi vao file:")
    print(f"   {os.path.abspath(csv_path)}")
    if output_mode == "append":
        print(">> LUU Y: voi session window (append mode), moi session CHI duoc in ra")
        print(f"   SAU KHI da 'dong' (tuc sau khi vuot qua watermark = {args.watermark}")
        print("   ke tu event cuoi cung cua session do). Dung hoang neu vai giay dau chua thay gi.")
    print(">> Nhan Ctrl+C de dung. Sau khi dung, mo file CSV tren de xem toan bo lich su.\n")

    csv_writer_fn = make_csv_writer(csv_path, args.window_type)

    query = (
        result.writeStream
        .outputMode(output_mode)
        .foreachBatch(lambda batch_df, batch_id: (
            batch_df.show(truncate=False),
            csv_writer_fn(batch_df, batch_id),
        ))
        .trigger(processingTime="5 seconds")
        .start()
    )

    query.awaitTermination()


def parse_args():
    parser = argparse.ArgumentParser(
        description="Spark Structured Streaming - so sanh tumbling/sliding/session window")
    parser.add_argument("--bootstrap-servers", default="localhost:9092")
    parser.add_argument("--topic", required=True)
    parser.add_argument("--window-type", required=True,
                         choices=["tumbling", "sliding", "session"])
    parser.add_argument("--window-size", default="1 minute")
    parser.add_argument("--slide-interval", default="30 seconds")
    parser.add_argument("--session-gap", default="30 seconds")
    parser.add_argument("--watermark", default="30 seconds")
    parser.add_argument("--output-csv", default=None,
                         help="Duong dan file CSV ghi ket qua (mac dinh: output/<window_type>_results.csv)")
    return parser.parse_args()


if __name__ == "__main__":
    main(parse_args())