"""Send synthetic events to Kafka. Usage: python src/producer.py --n 5000"""
import argparse
import time

from confluent_kafka import Producer

from events import generate_events


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--bootstrap", default="localhost:9092")
    p.add_argument("--topic", default="payments")
    p.add_argument("--n", type=int, default=2000)
    p.add_argument("--delay", type=float, default=0.01, help="seconds between messages")
    a = p.parse_args()
    producer = Producer({"bootstrap.servers": a.bootstrap})
    for msg in generate_events(a.n):
        producer.produce(a.topic, msg.encode())
        producer.poll(0)
        time.sleep(a.delay)
    producer.flush()
    print(f"sent {a.n} messages to {a.topic}")


if __name__ == "__main__":
    main()
