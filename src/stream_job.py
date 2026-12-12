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


def parse_pairs(pairs):
    """['a=b', 'c=d=e'] -> {'a': 'b', 'c': 'd=e'} (split on the first '=' only)."""
    out = {}
    for p in pairs or []:
        k, _, v = p.partition("=")
        if not k or not _:
            raise ValueError(f"expected key=value, got: {p!r}")
        out[k] = v
    return out


def build_spark(fmt="delta"):
    builder = SparkSession.builder.appName("streaming-payments")
    if fmt == "delta":  # Delta jars must be on the classpath (spark-submit --packages ...)
        builder = (builder.config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
                   .config("spark.sql.catalog.spark_catalog",
                           "org.apache.spark.sql.delta.catalog.DeltaCatalog"))
    return builder.getOrCreate()


def read_kafka(spark, bootstrap, topic, options=None):
    """options are passed to Kafka with the 'kafka.' prefix, e.g. security.protocol=SASL_SSL."""
    reader = (spark.readStream.format("kafka")
              .option("kafka.bootstrap.servers", bootstrap).option("subscribe", topic)
              .option("startingOffsets", "earliest").option("failOnDataLoss", "false"))
    for k, v in (options or {}).items():
        reader = reader.option(f"kafka.{k}", v)
    return reader.load().selectExpr("CAST(value AS STRING) AS value")


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--bootstrap", default="localhost:9092")
    p.add_argument("--topic", default="payments")
    p.add_argument("--out", default="/tmp/lake")
    p.add_argument("--checkpoints", default="/tmp/checkpoints")
    p.add_argument("--format", default="delta", choices=["delta", "parquet"])
    p.add_argument("--trigger", default="10 seconds",
                   help="e.g. '10 seconds', or 'availableNow' to process what is there and stop")
    p.add_argument("--kafka-option", action="append", default=[], metavar="KEY=VALUE",
                   help="repeatable, e.g. security.protocol=SASL_SSL")
    a = p.parse_args()
    spark = build_spark(a.format)
    raw = read_kafka(spark, a.bootstrap, a.topic, parse_pairs(a.kafka_option))
    queries = start_queries(raw, a.out, a.checkpoints, a.format, a.trigger)
    for q in queries:
        q.awaitTermination()


if __name__ == "__main__":
    main()
