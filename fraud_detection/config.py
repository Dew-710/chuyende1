from __future__ import annotations

import os
from pathlib import Path


ROOT_DIR = Path(__file__).resolve().parents[1]
DATA_DIR = ROOT_DIR / "data"
RAW_DIR = DATA_DIR / "raw"
OUTPUT_DIR = DATA_DIR / "output"
ARTIFACT_DIR = ROOT_DIR / "artifacts"

FEATURES_PATH = RAW_DIR / "features_sim.parquet"
LABELS_PATH = RAW_DIR / "labels.parquet"
CDR_PATH = RAW_DIR / "cdr.parquet"
MODEL_PATH = Path(os.getenv("MODEL_PATH", str(ARTIFACT_DIR / "model")))
METRICS_PATH = ARTIFACT_DIR / "metrics.json"
IMPORTANCE_PATH = ARTIFACT_DIR / "feature_importance.json"
BATCH_PREDICTIONS_PATH = OUTPUT_DIR / "batch_predictions"
LOCAL_STREAM_PATH = OUTPUT_DIR / "local_stream.jsonl"

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")
KAFKA_INPUT_TOPIC = os.getenv("KAFKA_INPUT_TOPIC", "cdr-events")
KAFKA_ALERT_TOPIC = os.getenv("KAFKA_ALERT_TOPIC", "fraud-alerts")
STREAM_OUTPUT_URI = os.getenv("STREAM_OUTPUT_URI", str(OUTPUT_DIR / "stream"))
HDFS_OUTPUT_URI = os.getenv("HDFS_OUTPUT_URI", "")


def ensure_directories() -> None:
    for path in (RAW_DIR, OUTPUT_DIR, ARTIFACT_DIR):
        path.mkdir(parents=True, exist_ok=True)

