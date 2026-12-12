# Streaming Payments Pipeline

Real-time pipeline for synthetic payment events: **Kafka -> Spark Structured Streaming -> lakehouse tables**.
It validates messages, removes producer-retry duplicates, handles late data with a watermark, and publishes
finalized per-merchant totals.

```
producer.py --> Kafka topic "payments" --> stream_job.py (Spark Structured Streaming)
                                              |-- dead_letter/       malformed or invalid messages, kept for review
                                              |-- payments/          validated, de-duplicated events
                                              '-- merchant_windows/  finalized 5-minute totals per merchant + currency
```

## Design decisions
- **Validation first.** Bad JSON, missing fields, non-positive amounts and unknown statuses go to `dead_letter`, not the void.
- **Bounded dedup state.** `dropDuplicatesWithinWatermark` on `event_id` with a 10-minute watermark, so state does not grow forever.
- **Append-mode windows.** A 5-minute window is written once, after the watermark passes it, so downstream readers never see a total change.
- **Checkpoints.** Each sink has its own checkpoint, so a restart resumes where it stopped.
- **Shared transforms.** `src/transforms.py` is plain DataFrame code, reused by the job and the tests.

## Known trade-offs
- **Late events are dropped.** An event older than the watermark is dropped from both the dedup state and the windows (the tests assert this). A production version would write late events to a separate table for backfill, or use a larger watermark.
- **Dedup is time-bounded.** A duplicate arriving after the watermark is not detected.
- **Finalization delay.** A window appears only after the watermark passes it, so output lags by the window size plus the watermark.
- **Delta output.** The job defaults to Delta, which is not tested in this repo; the tests use parquet through the same code path.

## Run the tests (no Kafka needed)
    pip install -r requirements.txt
    pytest -q tests

The streaming test feeds files through the same job code in order, injects a duplicate, a malformed message and a late event, and checks the dead letter table, the de-duplicated table and the window totals.

## Run with Kafka
    docker compose up -d
    python src/producer.py --n 5000
    spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.13:<spark-version>,io.delta:delta-spark_2.13:<delta-version> \
      src/stream_job.py --out /tmp/lake --checkpoints /tmp/checkpoints

Match the package versions to your Spark and Delta releases. This Kafka run has not been executed in the repo's CI, so check it on your machine and report any version issues.

## Ideas to extend
Schema Registry with Avro, a side output for late events, MERGE-based upserts, metrics on lag and dead letter rate, and Iceberg as the table format.
