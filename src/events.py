"""Synthetic payment events: normal, duplicate, late and malformed records."""
import json
import random
from datetime import datetime, timedelta

STATUSES = ["AUTHORIZED", "CAPTURED", "REFUNDED", "FAILED"]
CURRENCIES = ["USD", "EUR", "GBP", "INR"]


def generate_events(n=1000, seed=7, start=datetime(2026, 12, 1, 10, 0, 0),
                    dup_rate=0.03, late_rate=0.02, bad_rate=0.02):
    """Return n JSON strings. Event times increase over time; the rest are injected faults.

    - duplicates: an earlier event_id is sent again (producer retry)
    - late: event_time is 2 hours behind the event that carries it
    - malformed: broken JSON, missing fields, or a negative amount
    """
    r = random.Random(seed)
    out, sent, clock = [], [], start
    for i in range(n):
        clock += timedelta(seconds=r.randint(1, 20))
        roll = r.random()
        if roll < bad_rate:
            out.append(r.choice([
                "{not json",
                json.dumps({"event_id": f"E{i:07d}", "merchant_id": None}),
                json.dumps({"event_id": f"E{i:07d}", "merchant_id": "M001", "amount": "-5.00",
                            "currency": "USD", "status": "CAPTURED",
                            "event_time": clock.isoformat()}),
            ]))
            continue
        if sent and roll < bad_rate + dup_rate:
            out.append(r.choice(sent))
            continue
        event_time = clock - timedelta(hours=2) if roll > 1 - late_rate else clock
        msg = json.dumps({
            "event_id": f"E{i:07d}",
            "merchant_id": f"M{r.randint(1, 5):03d}",
            "amount": f"{r.uniform(1, 500):.2f}",
            "currency": r.choice(CURRENCIES),
            "status": r.choice(STATUSES),
            "event_time": event_time.isoformat(),
        })
        sent.append(msg)
        out.append(msg)
    return out
