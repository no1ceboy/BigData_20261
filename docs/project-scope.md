# FreewayPulse project scope

## Why this system

Freeway measurements can be missing, incomplete or implausible. Treating every value as reliable can create false congestion alerts and misleading forecasts. FreewayPulse will show traffic conditions together with their measurement quality, detect persistent low speeds, and predict detector speed exactly 15 minutes ahead and warn of congestion onset within the next 15 minutes. It will demonstrate how a distributed system ingests, corrects, processes and serves those results.

## Approved direction

Use Lambda Architecture: historical batch processing and model training, Kafka replay with Spark streaming, and shared MongoDB/Streamlit serving. Use Python, PySpark, HDFS/Parquet, Spark MLlib and GraphFrames where evidence supports graph analysis. Docker supports development; primary deployment is Kubernetes on Son's shared PC (reported 32 GB RAM), subject to measured acceptance. Linux cloud VMs are the fallback; classroom demonstration uses secure remote access. Ordinary laptops use component-level configurations. See [deployment strategy](deployment-strategy.md); hardware, networking and resource feasibility remain unverified. FastAPI is optional only if a separate API is justified. Prometheus/Grafana are optional monitoring tools, not substitutes for measured operational evidence.

Development data: I-205 north, 1–30 November 2026, 569,940 detector-time records, 72 observed detectors associated with 23 station IDs, five-minute resolution. The proposed final scope is I-205 north, I-5 north and I-84 east, June–November 2026, up to approximately 14.3 million observations. This is an estimate, subject to coverage, source conditions and capacity validation. No bulk download is authorized by preparation. D03 owns approved final acquisition. Weather is a planned secondary source subject to an early D01 feasibility decision before the final feature freeze; traffic-only operation remains the fallback. Incident enrichment remains optional.

The 72 detectors agree with PORTAL's freeway chart on sampled days. That is source-view correspondence, not independent physical validation. Other corridors need equivalent checks. Volume units and current road connectivity remain unresolved. See [source evidence](archive/phase00/phase00b-mainline-investigation.md), [dataset decision](archive/phase00/phase00-decision.md) and [repository audit](archive/phase01/phase01-repository-audit.md). Later dated findings supersede earlier conservative subsets; do not silently delete the earlier evidence.

## Deliverables and contribution

1. A reproducible raw-to-dashboard PORTAL pipeline with versioned metadata and quality flags.
2. Shared batch/stream transformations, correction handling and auditable reconciliation.
3. Detector and qualified station congestion summaries; persistent and recurring low-speed episodes.
4. Fifteen-minute speed forecasts and congestion-onset warnings using Spark MLlib, simple baselines and protected chronological evaluation; paired weather and quality-feature comparisons where feasible.
5. Measured Spark optimizations, failure/recovery and scaling experiments on declared hardware.
6. Cloud or Kubernetes demonstration, monitoring, documented lessons and final presentation.

All professor requirements in [requirements coverage](requirements-coverage.md) remain in scope for implementation/evaluation or explicit professor-approved disposition. [Experiment plan](experiment-plan.md) maps them to tasks; GraphFrames, UDFs and bucketing are not silently waived. Graph topology claims and spatial prediction features remain conditional on verified connections. A synthetic graph may demonstrate mechanics, but cannot support claims about the actual highway.

## Success and limits

Success means the acceptance fixture flows through ingestion, HDFS, batch/stream processing, MongoDB and dashboard with the specified counts/values; batch corrections supersede provisional results deterministically; 15-minute forecasting is evaluated without leakage; and the required experiments have reproducible evidence. A model need not beat persistence to yield an honest result, but comparisons and failure analysis must be reported. Show quality coverage with every aggregate. Never claim live traffic: input is historical replay. No guaranteed exactly-once operation, causal incident explanation, volume counts or validated bottleneck propagation without supporting evidence.

Final preparation: [D03](tasks/D03.md) owns final acquisition and immutable dataset acceptance; estimates are not promised counts. [Analytics design](analytics-design.md) defines issuance-relative forecasting, availability assumptions, prior November inspection and the sealed/fallback evaluation policy. Development on existing fixtures/November data does not depend on wider acquisition. See [final review](phase03-final-review.md) for the implementation handoff.
