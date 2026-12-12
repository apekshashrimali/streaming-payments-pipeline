import json
import os
import sys
import tempfile
import time

import pytest
from pyspark.sql import SparkSession

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
from events import generate_events  # noqa: E402
from stream_job import build_spark, parse_pairs, start_queries  # noqa: E402
from transforms import parse_events  # noqa: E402


@pytest.fixture(scope="module")
def spark():
    s = (SparkSession.builder.master("local[2]").config("spark.sql.shuffle.partitions", "2")
         .config("spark.ui.enabled", "false").getOrCreate())
    yield s
    s.stop()


def ev(i, merchant="M001", t="2026-12-01T10:00:10", amount="10.00", status="CAPTURED"):
    return json.dumps({"event_id": f"E{i}", "merchant_id": merchant, "amount": amount,
                       "currency": "USD", "status": status, "event_time": t})


def test_generator_is_deterministic_and_has_faults():
    a, b = generate_events(500), generate_events(500)
    assert a == b and len(a) == 500
    assert len(set(a)) < len(a)  # duplicates present


def test_validation_splits_good_and_bad(spark):
    rows = [ev(1), "{not json", json.dumps({"event_id": "E2"}), ev(3, amount="-1.00"),
            ev(4, status="UNKNOWN")]
    valid, dead = parse_events(spark.createDataFrame([(r,) for r in rows], ["value"]))
    assert [r.event_id for r in valid.collect()] == ["E1"]
    assert dead.count() == 4


def test_streaming_dedupe_window_and_dead_letter(spark):
    d = tempfile.mkdtemp()
    src = f"{d}/in"
    os.makedirs(src)
    batches = [
        # 1: normal traffic in two 5-minute windows, one duplicate, one malformed
        [ev(1, t="2026-12-01T10:00:10", amount="10.00"), ev(2, t="2026-12-01T10:01:00", amount="20.00"),
         ev(1, t="2026-12-01T10:00:10", amount="10.00"), ev(3, t="2026-12-01T10:06:00", amount="5.00"),
         "{not json"],
        # 2: a much later event moves the watermark past the first windows
        [ev(4, t="2026-12-01T12:00:00", amount="1.00")],
        # 3: one more later event lets batch 2's watermark take effect
        [ev(5, t="2026-12-01T12:30:00", amount="1.00")],
        # 4: a very late event for the 10:00 window (watermark is already past it)
        [ev(6, t="2026-12-01T10:02:00", amount="99.00"), ev(7, t="2026-12-01T12:31:00", amount="1.00")],
    ]
    base = time.time() - 1000
    for i, rows in enumerate(batches):
        path = f"{src}/b{i}.json"
        with open(path, "w") as f:
            f.write("\n".join(rows))
        # the file source reads in modification-time order; make the order explicit
        os.utime(path, (base + i * 10, base + i * 10))
    raw = (spark.readStream.format("text").option("maxFilesPerTrigger", 1).load(src))
    for q in start_queries(raw, f"{d}/out", f"{d}/ckpt", fmt="parquet", trigger="availableNow"):
        q.awaitTermination()

    payments = spark.read.parquet(f"{d}/out/payments")
    assert payments.filter("event_id = 'E1'").count() == 1          # duplicate removed
    assert spark.read.parquet(f"{d}/out/dead_letter").count() == 1   # malformed kept for review
    wins = {(r.merchant_id, str(r.window_start)): (r.events, float(r.captured_amount))
            for r in spark.read.parquet(f"{d}/out/merchant_windows").collect()}
    assert wins[("M001", "2026-12-01 10:00:00")] == (2, 30.0)        # E1 + E2, duplicate not double counted
    assert wins[("M001", "2026-12-01 10:05:00")] == (1, 5.0)
    # the late event must not change a finalized window
    assert wins[("M001", "2026-12-01 10:00:00")][1] == 30.0
    # documented trade-off: events older than the watermark are dropped by the stateful dedup too
    assert payments.filter("event_id = 'E6'").count() == 0


def test_parse_pairs_splits_on_first_equals():
    assert parse_pairs(["a=b", "sasl.jaas.config=x required k=\"v\";"]) == {
        "a": "b", "sasl.jaas.config": 'x required k="v";'}
    assert parse_pairs(None) == {}
    with pytest.raises(ValueError):
        parse_pairs(["no-equals"])


def test_parquet_session_needs_no_delta_jars(spark):
    s = build_spark("parquet")
    assert "Delta" not in s.conf.get("spark.sql.extensions", "")
