# Run E02 (Parquet Pruning + Multi-Join), A03 (Chronological MLlib), and A04 (Real GraphFrames JVM)
# inside the local Linux freewaypulse-app:pinned image (no Windows winutils.exe issues).
$ErrorActionPreference = "Stop"

docker run --rm `
  -v "${PWD}:/workspace" `
  -w /workspace `
  -e PYTHONPATH=/workspace/src `
  freewaypulse-app:pinned `
  spark-submit `
    --driver-memory 4g `
    --packages graphframes:graphframes:0.8.3-spark3.5-s_2.12 `
    scripts/run_spark_rubric.py
