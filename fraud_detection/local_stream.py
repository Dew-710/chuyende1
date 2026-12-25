from __future__ import annotations

import argparse
import json
import time
from datetime import datetime, timezone

from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from fraud_detection.config import FEATURES_PATH, LABELS_PATH, LOCAL_STREAM_PATH, MODEL_PATH, ensure_directories
from fraud_detection.spark import build_spark, java_model_transform, load_java_pipeline_model


def main() -> None:
    parser = argparse.ArgumentParser(description="Mô phỏng streaming cục bộ không cần Kafka")
    parser.add_argument("--batch-size", type=int, default=100)
    parser.add_argument("--interval", type=float, default=0.5)
    parser.add_argument("--limit", type=int, default=1000)
    args = parser.parse_args()

    ensure_directories()
    spark = build_spark("telecom-fraud-local-stream")
    model = load_java_pipeline_model(spark, MODEL_PATH)
    data = (
        spark.read.parquet(str(FEATURES_PATH))
        .join(spark.read.parquet(str(LABELS_PATH)), "sim_idx")
        .filter(F.col("split") == "test")
        .withColumn("_stream_order", F.row_number().over(Window.orderBy(F.rand(seed=42))))
        .filter(F.col("_stream_order") <= args.limit)
    )
    record_count = data.count()
    LOCAL_STREAM_PATH.parent.mkdir(parents=True, exist_ok=True)
    LOCAL_STREAM_PATH.write_text("", encoding="utf-8")

    for offset in range(0, record_count, args.batch_size):
        batch = data.filter(
            (F.col("_stream_order") > offset) & (F.col("_stream_order") <= offset + args.batch_size)
        )
        scored = (
            java_model_transform(model, batch)
            .withColumn("fraud_probability", vector_to_array("probability")[1])
            .select("sim_idx", "label_scam", "prediction", "fraud_probability", "scam_type", "archetype")
        )
        now = datetime.now(timezone.utc).isoformat()
        with LOCAL_STREAM_PATH.open("a", encoding="utf-8") as output:
            for row in scored.toLocalIterator():
                event = row.asDict(recursive=True)
                event["event_time"] = now
                output.write(json.dumps(event, ensure_ascii=True) + "\n")
        print(f"Processed {min(offset + args.batch_size, record_count)}/{record_count} events")
        time.sleep(args.interval)
    spark.stop()


if __name__ == "__main__":
    main()

