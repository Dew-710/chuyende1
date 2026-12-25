$ErrorActionPreference = "Stop"

Write-Host "=== Docker services ==="
docker compose ps namenode datanode resourcemanager nodemanager historyserver

Write-Host "=== HDFS report ==="
docker exec telecom-namenode hdfs dfsadmin -report

Write-Host "=== HDFS paths ==="
docker exec telecom-namenode hdfs dfs -ls -h /telecom

Write-Host "=== YARN nodes ==="
docker exec telecom-resourcemanager yarn node -list

Write-Host "=== YARN queues ==="
docker exec telecom-resourcemanager yarn queue -status default

