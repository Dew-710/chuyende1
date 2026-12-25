from __future__ import annotations

import argparse
import json
import time

import pandas as pd
from kafka import KafkaProducer

from fraud_detection.config import FEATURES_PATH, KAFKA_BOOTSTRAP_SERVERS, KAFKA_INPUT_TOPIC, LABELS_PATH


def json_value(value: object) -> object:
    if pd.isna(value):
        return None
    if hasattr(value, "item"):
        return value.item()
    return value


def main() -> None:
    parser = argparse.ArgumentParser(description="Phát các feature CDR vào Kafka")
    parser.add_argument("--interval", type=float, default=0.05)
    parser.add_argument("--limit", type=int, default=0)
    args = parser.parse_args()

    features = pd.read_parquet(FEATURES_PATH)
    labels = pd.read_parquet(LABELS_PATH)
    events = features.merge(labels, on="sim_idx").query("split == 'test'").sample(frac=1, random_state=42)
    if args.limit:
        events = events.head(args.limit)

    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda value: json.dumps(value, separators=(",", ":")).encode("utf-8"),
        acks="all",
    )
    for index, row in enumerate(events.to_dict(orient="records"), start=1):
        event = {key: json_value(value) for key, value in row.items()}
        producer.send(KAFKA_INPUT_TOPIC, key=str(event["sim_idx"]).encode("utf-8"), value=event)
        if index % 100 == 0:
            producer.flush()
            print(f"Sent {index}/{len(events)} events")
        time.sleep(args.interval)
    producer.flush()
    producer.close()


if __name__ == "__main__":
    main()

