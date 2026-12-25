from __future__ import annotations

import os
import sys
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.dataframe import DataFrame


def build_spark(app_name: str, *, kafka: bool = False) -> SparkSession:
    python_executable = os.getenv("PYSPARK_PYTHON", sys.executable)
    os.environ["PYSPARK_PYTHON"] = python_executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = os.getenv("PYSPARK_DRIVER_PYTHON", python_executable)
    if os.name == "nt" and "HADOOP_HOME" not in os.environ:
        local_hadoop_home = Path(__file__).resolve().parents[1] / "tools" / "hadoop"
        if (local_hadoop_home / "bin" / "winutils.exe").exists():
            os.environ["HADOOP_HOME"] = str(local_hadoop_home)
            os.environ["hadoop.home.dir"] = str(local_hadoop_home)
            native_option = f"-Djava.library.path={local_hadoop_home / 'bin'}"
            java_options = os.environ.get("JAVA_TOOL_OPTIONS", "")
            if native_option not in java_options:
                os.environ["JAVA_TOOL_OPTIONS"] = f"{java_options} {native_option}".strip()
    builder = (
        SparkSession.builder.appName(app_name)
        .master(os.getenv("SPARK_MASTER", "local[*]"))
        .config("spark.pyspark.python", python_executable)
        .config("spark.pyspark.driver.python", python_executable)
        .config("spark.sql.shuffle.partitions", os.getenv("SPARK_SHUFFLE_PARTITIONS", "8"))
        .config("spark.driver.memory", os.getenv("SPARK_DRIVER_MEMORY", "2g"))
        .config("spark.hadoop.dfs.client.use.datanode.hostname", "true")
        .config("spark.ui.showConsoleProgress", "false")
    )
    if kafka:
        builder = builder.config(
            "spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5",
        )
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel(os.getenv("SPARK_LOG_LEVEL", "WARN"))
    return spark


def load_java_pipeline_model(spark: SparkSession, model_path: Path):
    normalized_path = str(model_path.resolve()).replace("\\", "/")
    return spark._jvm.org.apache.spark.ml.PipelineModel.load(normalized_path)


def java_model_transform(java_model, frame: DataFrame) -> DataFrame:
    return DataFrame(java_model.transform(frame._jdf), frame.sparkSession)

