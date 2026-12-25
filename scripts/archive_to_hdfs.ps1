$ErrorActionPreference = "Stop"
$streamDirectory = Resolve-Path ".\data\output\stream"
$latestPrediction = Get-ChildItem -LiteralPath $streamDirectory -Filter "*.json" -File |
    Sort-Object LastWriteTime -Descending |
    Select-Object -First 1

if (-not $latestPrediction) {
    throw "No streaming JSON output was found. Run the Spark streaming job first."
}

$timestamp = Get-Date -Format "yyyyMMdd-HHmmss"
$hdfsTarget = "/telecom/predictions/predictions-$timestamp.json"
docker cp $latestPrediction.FullName "telecom-namenode:/tmp/predictions.json"
docker exec telecom-namenode hdfs dfs -put "/tmp/predictions.json" $hdfsTarget
docker exec telecom-namenode hdfs dfs -ls -h $hdfsTarget
