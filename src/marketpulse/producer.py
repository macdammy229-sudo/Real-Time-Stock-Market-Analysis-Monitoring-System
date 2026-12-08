"""Demo or JSONL Kafka producer. Replace the demo with an approved source adapter."""

import json
import os
import sys
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from random import uniform

from kafka import KafkaProducer
from kafka.errors import KafkaError

from marketpulse.contract import normalize_event


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def demo_events():
    symbols = [s.strip().upper() for s in os.getenv("SYMBOLS", "AAPL,MSFT,NVDA").split(",") if s.strip()]
    prices = {symbol: uniform(80, 500) for symbol in symbols}
    while True:
        for symbol in symbols:
            prices[symbol] = max(1.0, prices[symbol] * (1 + uniform(-0.002, 0.002)))
            score = round(uniform(-1, 1), 3)
            yield {
                "event_id": str(uuid.uuid4()),
                "symbol": symbol,
                "event_ts": utc_now(),
                "price": round(prices[symbol], 4),
                "volume": int(uniform(1, 5000)),
                "source": "synthetic-demo",
                "sentiment_score": score,
                "sentiment_label": "positive" if score > 0.2 else "negative" if score < -0.2 else "neutral",
            }
        time.sleep(max(0.05, float(os.getenv("PRODUCER_INTERVAL_SECONDS", "1"))))


def jsonl_events(path: str):
    with Path(path).open("r", encoding="utf-8") as source_file:
        for line_number, line in enumerate(source_file, start=1):
            if not line.strip():
                continue
            try:
                yield normalize_event(json.loads(line))
            except (json.JSONDecodeError, ValueError) as exc:
                print(f"Skipping JSONL line {line_number}: {exc}", file=sys.stderr)


def main() -> None:
    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")
    topic = os.getenv("KAFKA_TOPIC", "market.ticks")
    producer = KafkaProducer(
        bootstrap_servers=[host.strip() for host in bootstrap.split(",")],
        value_serializer=lambda value: json.dumps(value, separators=(",", ":")).encode("utf-8"),
        acks="all",
        retries=10,
        key_serializer=lambda key: key.encode("utf-8"),
    )
    events = jsonl_events(os.environ["INPUT_JSONL"]) if os.getenv("INPUT_JSONL") else demo_events()
    try:
        for raw_event in events:
            event = normalize_event(raw_event)
            producer.send(topic, key=event["symbol"], value=event)
            producer.flush(timeout=10)
            print(f"published {event['event_id']} {event['symbol']} {event['event_ts']}")
    except KeyboardInterrupt:
        print("Stopping producer.")
    except KafkaError as exc:
        raise SystemExit(f"Kafka publish failed: {exc}") from exc
    finally:
        producer.close(timeout=10)


if __name__ == "__main__":
    main()
