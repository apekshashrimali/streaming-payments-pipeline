"""Pure DataFrame transforms, shared by the streaming job and the tests."""
from pyspark.sql import DataFrame, functions as F, types as T

RAW_SCHEMA = T.StructType([T.StructField(c, T.StringType()) for c in
                           ("event_id", "merchant_id", "amount", "currency", "status", "event_time")])
VALID_STATUSES = ["AUTHORIZED", "CAPTURED", "REFUNDED", "FAILED"]
VALID_CURRENCIES = ["USD", "EUR", "GBP", "INR"]


def parse_events(raw: DataFrame):
    """raw has a string column `value`. Returns (valid, dead_letter)."""
    e = F.from_json("value", RAW_SCHEMA)
    typed = raw.select(
        "value",
        e["event_id"].alias("event_id"),
        e["merchant_id"].alias("merchant_id"),
        e["amount"].cast("decimal(18,2)").alias("amount"),
        e["currency"].alias("currency"),
        e["status"].alias("status"),
        F.to_timestamp(e["event_time"]).alias("event_time"),
    )
    ok = F.coalesce(
        F.col("event_id").isNotNull() & F.col("merchant_id").isNotNull()
        & (F.col("amount") > 0) & F.col("event_time").isNotNull()
        & F.col("status").isin(VALID_STATUSES) & F.col("currency").isin(VALID_CURRENCIES),
        F.lit(False))
    valid = typed.filter(ok).drop("value")
    dead_letter = typed.filter(~ok).select(F.col("value").alias("raw_value"))
    return valid, dead_letter


def dedupe(valid: DataFrame, watermark="10 minutes") -> DataFrame:
    """Drop repeated event_ids seen within the watermark. State is bounded, not infinite."""
    return (valid.withWatermark("event_time", watermark)
            .dropDuplicatesWithinWatermark(["event_id"]))


def merchant_windows(deduped: DataFrame, window="5 minutes") -> DataFrame:
    """Per merchant and currency totals in event-time windows (needs the watermark from dedupe)."""
    return (deduped
            .groupBy(F.window("event_time", window).alias("w"), "merchant_id", "currency")
            .agg(F.count("*").alias("events"),
                 F.sum(F.when(F.col("status") == "CAPTURED", F.col("amount")).otherwise(0))
                  .cast("decimal(18,2)").alias("captured_amount"))
            .select(F.col("w.start").alias("window_start"), F.col("w.end").alias("window_end"),
                    "merchant_id", "currency", "events", "captured_amount"))
