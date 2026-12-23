# R03 — Ingestion & Dashboard Demo Runbook

## 1. Demo Flow (Replay → Provisional → Correction → Forecasts → Visualization)
1. **Replay historical PORTAL input (`I01`):**
   ```powershell
   python -m freewaypulse.producer.portal --config <replay.json>
   ```
   - Streams `I205N_2025-06_to_2025-11_5min.json` (**847.66 MB / 4,040,480 rows**) in bounded 64 KB chunks, emitting canonical UTC events to `freewaypulse.portal.events.v1` and malformed rows to `freewaypulse.portal.quarantine.v1`.
2. **Vertical slice verification (`I02` — `reports/I02/results.json`):**
   ```powershell
   python -m freewaypulse.integration --config empty.json
   ```
   - **Measured Result:** **40/40 assertions passed** (`raw_rows=20`, `unique_revisions=19`, `unique_logical_events=18`, `exact_duplicate_rows=1`, `unresolved_conflict_events=1`, DST UTC verified, batch-over-stream precedence verified).
3. **Interactive Demo Visualization (`I03`):**
   - **Primary Presentation View (Zero-server Plotly HTML):**
     ```powershell
     python scripts/build_demo_html.py --max-rows 200000
     Start-Process "reports\I03\demo_dashboard.html"
     ```
     - Features 3 focused tabs: *1. Forecast Explorer* (interactive detector switcher, drag-to-zoom, Actual vs ML Forecast vs Persistence), *2. Bottlenecks & Quality* (clickable bottleneck table, **849 missing speed** & **52,682 incomplete readings** audited on 200k rows), and *3. Spark & ML Proof (4M Rows)*.
   - **Live Serving Option (Streamlit + MongoDB):**
     ```powershell
     streamlit run src/freewaypulse/dashboard/app.py
     ```

## 2. Network / Reconnect Plan
- The Plotly HTML artifact (`reports/I03/demo_dashboard.html`) runs directly in any browser without requiring live database connectivity during classroom presentations; the Streamlit app uses stateless bounded MongoDB queries (`<= 1000` rows) and displays explicit connection diagnostics if MongoDB is unreachable.
