from __future__ import annotations

from pathlib import Path

from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F

from fraud_detection.config import (
    FEATURES_PATH,
    HDFS_OUTPUT_URI,
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_INPUT_TOPIC,
    LABELS_PATH,
    MODEL_PATH,
    STREAM_OUTPUT_URI,
)
from fraud_detection.spark import build_spark, java_model_transform, load_java_pipeline_model


def main() -> None:
    spark = build_spark("telecom-fraud-streaming", kafka=True)
    model = load_java_pipeline_model(spark, MODEL_PATH)
    schema = spark.read.parquet(str(FEATURES_PATH)).join(
        spark.read.parquet(str(LABELS_PATH)), "sim_idx"
    ).schema

    source = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", KAFKA_INPUT_TOPIC)
        .option("startingOffsets", "earliest")
        .load()
    )
    parsed = source.select(
        F.from_json(F.col("value").cast("string"), schema).alias("event"),
        F.col("timestamp").alias("event_time"),
    ).select("event.*", "event_time")
    scored = (
        java_model_transform(model, parsed)
        .withColumn("fraud_probability", vector_to_array("probability")[1])
        .select(
            "event_time",
            "sim_idx",
            F.col("label_scam").alias("label"),
            "prediction",
            "fraud_probability",
            "scam_type",
            "archetype",
            "out_per_day",
            "uniq_callees_per_day",
            "night_frac",
            "ring_density",
        )
    )

    Path(STREAM_OUTPUT_URI).mkdir(parents=True, exist_ok=True)
    queries = [
        scored.writeStream.format("json")
        .outputMode("append")
        .option("path", STREAM_OUTPUT_URI)
        .option("checkpointLocation", str(Path("data/checkpoints/local").resolve()))
        .start()
    ]
    if HDFS_OUTPUT_URI:
        queries.append(
            scored.writeStream.format("parquet")
            .outputMode("append")
            .option("path", HDFS_OUTPUT_URI)
            .option("checkpointLocation", "hdfs://localhost:9000/telecom/checkpoints/predictions-v3")
            .start()
        )
    spark.streams.awaitAnyTermination()
    for query in queries:
        query.stop()


if __name__ == "__main__":
    main()

