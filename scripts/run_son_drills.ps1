# One-command runner for Son's PC:
# 1. Runs real PySpark Structured Streaming (append/update/complete + watermark + checkpoint restart)
#    -> reports/S03/spark_streaming_results.json
# 2. Runs isolated 1-NameNode + 2-DataNode HDFS replication & failover drill (zero host ports)
#    -> reports/E04/hdfs_replication_results.json
# Does NOT touch Son's running MongoDB, Streamlit, Kafka, or Tailscale deployment.

$ErrorActionPreference = "Stop"

# Auto-detect existing local Spark Docker image
$sparkImage = $null
foreach ($cand in @("freewaypulse-app:pinned", "freewaypulse-worker:ops")) {
    $exists = docker image inspect $cand 2>$null
    if ($LASTEXITCODE -eq 0) {
        $sparkImage = $cand
        break
    }
}
if (-not $sparkImage) {
    throw "No local Spark image found (expected freewaypulse-app:pinned or freewaypulse-worker:ops)."
}
Write-Host "=== [1/2] Running real Spark Structured Streaming drill using $sparkImage ===" -ForegroundColor Cyan
docker run --rm `
    -v "${PWD}:/workspace" `
    -w /workspace `
    -e PYTHONPATH=/workspace/src `
    $sparkImage `
    python scripts/run_spark_streaming_evidence.py

Write-Host "`n=== [2/2] Running isolated 2-DataNode HDFS replication & failover drill ===" -ForegroundColor Cyan
python scripts/run_hdfs_multinode_drill.py

Write-Host "`n=== DONE! Verify and push just the 2 JSON evidence files ===" -ForegroundColor Green
Write-Host "git add reports/S03/spark_streaming_results.json reports/E04/hdfs_replication_results.json"
Write-Host 'git commit -m "chore(evidence): add real Spark streaming (S03) and 2-DataNode HDFS failover (E04)"'
Write-Host "git push origin main"
