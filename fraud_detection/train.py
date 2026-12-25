from __future__ import annotations

import json
import shutil
from pathlib import Path

from pyspark.ml import Pipeline
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator, MulticlassClassificationEvaluator
from pyspark.ml.feature import Imputer, VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import DataFrame, functions as F

from fraud_detection.config import (
    BATCH_PREDICTIONS_PATH,
    FEATURES_PATH,
    IMPORTANCE_PATH,
    LABELS_PATH,
    METRICS_PATH,
    MODEL_PATH,
    ensure_directories,
)
from fraud_detection.features import numeric_feature_columns
from fraud_detection.spark import build_spark


def evaluate(predictions: DataFrame) -> dict[str, float | int]:
    binary = BinaryClassificationEvaluator(labelCol="label", rawPredictionCol="rawPrediction")
    multi = MulticlassClassificationEvaluator(labelCol="label", predictionCol="prediction")
    counts = {
        (int(row.label), int(row.prediction)): row["count"]
        for row in predictions.groupBy("label", "prediction").count().collect()
    }
    return {
        "area_under_pr": binary.setMetricName("areaUnderPR").evaluate(predictions),
        "area_under_roc": binary.setMetricName("areaUnderROC").evaluate(predictions),
        "accuracy": multi.setMetricName("accuracy").evaluate(predictions),
        "precision": multi.setMetricName("precisionByLabel").setMetricLabel(1.0).evaluate(predictions),
        "recall": multi.setMetricName("recallByLabel").setMetricLabel(1.0).evaluate(predictions),
        "f1": multi.setMetricName("fMeasureByLabel").setMetricLabel(1.0).evaluate(predictions),
        "true_negative": counts.get((0, 0), 0),
        "false_positive": counts.get((0, 1), 0),
        "false_negative": counts.get((1, 0), 0),
        "true_positive": counts.get((1, 1), 0),
        "test_records": predictions.count(),
    }


def main() -> None:
    ensure_directories()
    if not FEATURES_PATH.exists() or not LABELS_PATH.exists():
        raise FileNotFoundError("Thiếu dataset. Chạy: python scripts/download_dataset.py")

    spark = build_spark("telecom-fraud-training")
    features = spark.read.parquet(str(FEATURES_PATH))
    labels = spark.read.parquet(str(LABELS_PATH))
    data = features.join(labels, "sim_idx", "inner").withColumn("label", F.col("label_scam").cast("double"))

    train = data.filter(F.col("split") == "train")
    test = data.filter(F.col("split") == "test")
    if test.limit(1).count() == 0:
        train, test = data.randomSplit([0.8, 0.2], seed=42)

    feature_columns = numeric_feature_columns(features.dtypes)
    imputed_columns = [f"{column}__imputed" for column in feature_columns]
    class_counts = {int(row.label): row["count"] for row in train.groupBy("label").count().collect()}
    negative_count = class_counts.get(0, 1)
    positive_count = class_counts.get(1, 1)
    positive_weight = negative_count / max(positive_count, 1)
    train = train.withColumn(
        "class_weight",
        F.when(F.col("label") == 1.0, F.lit(float(positive_weight))).otherwise(F.lit(1.0)),
    )

    pipeline = Pipeline(
        stages=[
            Imputer(inputCols=feature_columns, outputCols=imputed_columns, strategy="median"),
            VectorAssembler(inputCols=imputed_columns, outputCol="features"),
            RandomForestClassifier(
                labelCol="label",
                featuresCol="features",
                weightCol="class_weight",
                numTrees=120,
                maxDepth=10,
                minInstancesPerNode=2,
                featureSubsetStrategy="sqrt",
                seed=42,
            ),
        ]
    )
    model = pipeline.fit(train)
    predictions = model.transform(test).cache()
    metrics = evaluate(predictions)
    metrics.update(
        {
            "train_records": train.count(),
            "feature_count": len(feature_columns),
            "positive_class_weight": positive_weight,
        }
    )

    model.write().overwrite().save(str(MODEL_PATH))
    Path(METRICS_PATH).write_text(json.dumps(metrics, indent=2), encoding="utf-8")

    rf_model = model.stages[-1]
    importances = sorted(
        (
            {"feature": name, "importance": float(score)}
            for name, score in zip(feature_columns, rf_model.featureImportances.toArray(), strict=True)
        ),
        key=lambda item: item["importance"],
        reverse=True,
    )
    Path(IMPORTANCE_PATH).write_text(json.dumps(importances, indent=2), encoding="utf-8")

    if BATCH_PREDICTIONS_PATH.exists():
        shutil.rmtree(BATCH_PREDICTIONS_PATH)
    (
        predictions.withColumn("fraud_probability", vector_to_array("probability")[1])
        .select(
            "sim_idx",
            "label",
            "prediction",
            "fraud_probability",
            "scam_type",
            "archetype",
            "evasive",
            "out_per_day",
            "uniq_callees_per_day",
            "ans_rate_out",
            "night_frac",
            "ring_density",
        )
        .coalesce(1)
        .write.mode("overwrite")
        .parquet(str(BATCH_PREDICTIONS_PATH))
    )
    print(json.dumps(metrics, indent=2))
    spark.stop()


if __name__ == "__main__":
    main()

