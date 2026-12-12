#!/usr/bin/env bash
# One-command demo: local Kafka in Docker -> producer -> Spark streaming job -> parquet tables.
# Works inside a GitHub Codespace; nothing to install on your own machine.
set -euo pipefail
cd "$(dirname "$0")/.."

SPARK_VER=$(python -c "import pyspark; print(pyspark.__version__)")
OUT=/tmp/lake; CKPT=/tmp/checkpoints
rm -rf "$OUT" "$CKPT"

docker compose up -d
echo "waiting for Kafka..."
for i in $(seq 1 30); do
  docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list >/dev/null 2>&1 && break
  sleep 2
done

python src/producer.py --n "${1:-3000}" --delay 0.001

spark-submit --packages "org.apache.spark:spark-sql-kafka-0-10_2.13:${SPARK_VER}" \
  src/stream_job.py --format parquet --trigger availableNow --out "$OUT" --checkpoints "$CKPT"

python - <<PY
from pyspark.sql import SparkSession
s = SparkSession.builder.master("local[1]").getOrCreate()
s.sparkContext.setLogLevel("ERROR")
for t in ("payments", "dead_letter", "merchant_windows"):
    print(f"{t}: {s.read.parquet('$OUT/' + t).count()} rows")
s.read.parquet("$OUT/merchant_windows").orderBy("window_start", "merchant_id").show(10, False)
PY
