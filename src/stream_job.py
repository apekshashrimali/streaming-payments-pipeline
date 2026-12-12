"""Kafka -> Spark Structured Streaming -> Delta (or parquet) lakehouse tables.

  dead_letter/      raw messages that failed validation
  payments/         validated, de-duplicated events
  merchant_windows/ finalized 5-minute totals (append mode, after the watermark passes)
"""
import argparse

from pyspark.sql import SparkSession

from transforms import dedupe, merchant_windows, parse_events


def start_queries(raw_stream, out_dir, ckpt_dir, fmt="delta", trigger=None):
    valid, dead = parse_events(raw_stream)
    deduped = dedupe(valid)
    wins = merchant_windows(deduped)

    def sink(df, name):
        w = (df.writeStream.format(fmt).outputMode("append")
             .option("checkpointLocation", f"{ckpt_dir}/{name}").queryName(name))
        if trigger == "availableNow":
            w = w.trigger(availableNow=True)
        elif trigger:
            w = w.trigger(processingTime=trigger)
        return w.start(f"{out_dir}/{name}")

    return [sink(dead, "dead_letter"), sink(deduped, "payments"), sink(wins, "merchant_windows")]


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--bootstrap", default="localhost:9092")
    p.add_argument("--topic", default="payments")
    p.add_argument("--out", default="/tmp/lake")
    p.add_argument("--checkpoints", default="/tmp/checkpoints")
    p.add_argument("--format", default="delta")
    p.add_argument("--trigger", default="10 seconds")
    a = p.parse_args()
    spark = (SparkSession.builder.appName("streaming-payments")
             .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
             .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
             .getOrCreate())
    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", a.bootstrap).option("subscribe", a.topic)
           .option("startingOffsets", "earliest").option("failOnDataLoss", "false").load()
           .selectExpr("CAST(value AS STRING) AS value"))
    queries = start_queries(raw, a.out, a.checkpoints, a.format, a.trigger)
    for q in queries:
        q.awaitTermination()


if __name__ == "__main__":
    main()
