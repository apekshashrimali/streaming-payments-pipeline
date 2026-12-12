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
- **Delta output.** Delta output is not tested in this repo; the tests and the cloud demo use parquet through the same code path.

## Run the tests (no Kafka needed)
    pip install -r requirements.txt
    pytest -q test

The streaming test feeds files through the same job code in order, injects a duplicate, a malformed message and a late event, and checks the dead letter table, the de-duplicated table and the window totals.

## Run in the cloud with Kafka (nothing to install)
Use a GitHub Codespace, a browser-based VS Code with Java, Python and Docker (see `.devcontainer/`).

1. On this repo: **Code > Codespaces > Create codespace on main**.
2. In the terminal: `./scripts/demo.sh` (optional argument: number of events, default 3000).

The script starts a Kafka broker in Docker, sends synthetic events, runs the Spark job once over everything
(`--trigger availableNow`, parquet output), and prints the row count of each table plus the window totals.
Stop the Codespace when you finish, since the free allowance is limited.

Explore on your own: open the producer in `src/events.py`, change `dup_rate`, `late_rate` or `bad_rate`, rerun, and
watch the dead letter and window tables change.

## Optional: managed Kafka (Confluent Cloud example)
Create a cluster and an API key in Confluent Cloud, create a topic `payments`, then from the Codespace:

    export KAFKA_BOOTSTRAP=<bootstrap-server>:9092 KEY=<api-key> SECRET=<api-secret>
    python src/producer.py --bootstrap $KAFKA_BOOTSTRAP --config security.protocol=SASL_SSL \
      --config sasl.mechanisms=PLAIN --config sasl.username=$KEY --config sasl.password=$SECRET
    spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.13:$(python -c "import pyspark;print(pyspark.__version__)") \
      src/stream_job.py --format parquet --trigger availableNow --bootstrap $KAFKA_BOOTSTRAP \
      --kafka-option security.protocol=SASL_SSL --kafka-option sasl.mechanism=PLAIN \
      --kafka-option "sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username=\"$KEY\" password=\"$SECRET\";"

Never commit keys. Check the provider's current free tier and trial terms before signing up, and delete the cluster when done.

## Run on your own machine
    docker compose up -d
    python src/producer.py --n 5000
    spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.13:<spark-version> src/stream_job.py --format parquet

Use `--format delta` only with a matching `io.delta:delta-spark` package added to `--packages`.

**Verification status:** the unit and streaming tests pass locally and are set to run in GitHub Actions. The Docker, Codespaces and managed-Kafka steps above have not been run end to end yet; confirm them and fix any version issues before relying on them.

## Ideas to extend
Schema Registry with Avro, a side output for late events, MERGE-based upserts, metrics on lag and dead letter rate, and Iceberg as the table format.
