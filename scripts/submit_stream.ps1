$ErrorActionPreference = "Stop"
$env:PYTHONPATH = (Resolve-Path ".").Path
$pythonExecutable = (Resolve-Path ".\.venv\Scripts\python.exe").Path
$env:PYSPARK_PYTHON = $pythonExecutable
$env:PYSPARK_DRIVER_PYTHON = $pythonExecutable
$env:SPARK_HOME = (Resolve-Path ".\.venv\Lib\site-packages\pyspark").Path
$env:HADOOP_HOME = (Resolve-Path ".\tools\hadoop").Path
$env:JAVA_TOOL_OPTIONS = "-Djava.library.path=$env:HADOOP_HOME\bin"
$packages = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5"
& .\.venv\Scripts\spark-submit.cmd --packages $packages .\fraud_detection\stream_job.py

