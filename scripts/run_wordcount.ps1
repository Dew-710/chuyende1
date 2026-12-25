$ErrorActionPreference = "Stop"

$inputText = "fraud alerts arrive from kafka`nfraud alerts are scored by spark`nhadoop stores fraud predictions"
$encoded = [Convert]::ToBase64String([Text.Encoding]::UTF8.GetBytes($inputText))

$hdfs = "/opt/hadoop-3.2.1/bin/hdfs"
$yarn = "/opt/hadoop-3.2.1/bin/yarn"
$examplesJar = "/opt/hadoop-3.2.1/share/hadoop/mapreduce/hadoop-mapreduce-examples-3.2.1.jar"

docker exec telecom-resourcemanager bash -lc "echo $encoded | base64 -d | $hdfs dfs -put -f - /telecom/mapreduce-input.txt"
docker exec telecom-resourcemanager bash -lc "$hdfs dfs -rm -r -f /telecom/mapreduce-output >/dev/null 2>&1 || true; $yarn jar $examplesJar wordcount /telecom/mapreduce-input.txt /telecom/mapreduce-output"
docker exec telecom-resourcemanager $hdfs dfs -cat /telecom/mapreduce-output/part-r-00000
