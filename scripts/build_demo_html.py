"""Generate a clean, interactive, self-contained HTML demo dashboard (Task I03).

Features:
- Streams ``data/portal/portal_data/I205N_2025-06_to_2025-11_5min.json`` in bounded chunks.
- Fits a causal regularized linear model per detector (75% chronological train, held-out test)
  for the top 12 detectors so presenters can switch detectors interactively.
- Uses Plotly.js for native drag-to-zoom, pan, spike-line hover, and 1-click reset.
- Organizes the demo into 3 focused tabs:
    1. Forecast & Detector Explorer (WHAT NEXT)
    2. Bottlenecks & Data Quality (WHERE & HOW LONG)
    3. Spark & ML Benchmarks (4M-row rubric evidence from reports/)
"""

from __future__ import annotations

import argparse
from collections import Counter, defaultdict
from datetime import datetime, timezone
import json
from pathlib import Path
from typing import Any, Dict, List

import numpy as np
import pandas as pd

from freewaypulse.config import ROOT
from freewaypulse.producer.portal import iter_portal_raw_rows


def _load_json_if_exists(path: Path) -> Dict[str, Any] | None:
    if path.is_file():
        return json.loads(path.read_text(encoding="utf-8-sig"))
    return None


def _fit_holdout_series(points: List[Dict[str, Any]], max_plot: int = 144) -> Dict[str, Any]:
    """Fit causal ridge regression on first 75% of points and return held-out series + MAEs."""
    if len(points) < 40:
        return {"series": [], "ml_mae": None, "persist_mae": None}

    xs, ys = [], []
    for i in range(2, len(points) - 3):
        xs.append([
            1.0,
            points[i]["speed"],
            points[i - 1]["speed"],
            points[i - 2]["speed"],
            points[i]["occ"],
        ])
        ys.append(points[i + 3]["speed"])

    split = max(10, int(len(xs) * 0.75))
    X_tr, y_tr = np.array(xs[:split]), np.array(ys[:split])
    reg = np.eye(X_tr.shape[1]) * 0.5
    reg[0, 0] = 0.0
    weights = np.linalg.solve(X_tr.T @ X_tr + reg, X_tr.T @ y_tr)

    start_k = max(split, len(xs) - max_plot)
    out_series = []
    ml_errs, p_errs = [], []
    for k in range(start_k, len(xs)):
        tgt = points[k + 3]
        iss = points[k]
        ml_pred = float(np.clip(np.dot(xs[k], weights), 0.0, 120.0))
        p_pred = float(iss["speed"])
        actual = float(tgt["speed"])
        ml_errs.append(abs(actual - ml_pred))
        p_errs.append(abs(actual - p_pred))
        out_series.append({
            "time": tgt["time"],
            "issuance_time": iss["time"],
            "actual": round(actual, 2),
            "ml": round(ml_pred, 2),
            "persist": round(p_pred, 2),
        })

    return {
        "series": out_series,
        "ml_mae": round(sum(ml_errs) / len(ml_errs), 2) if ml_errs else None,
        "persist_mae": round(sum(p_errs) / len(p_errs), 2) if p_errs else None,
    }


def build_demo_payload(
    json_path: Path,
    detectors_parquet: Path,
    max_rows: int = 200_000,
) -> Dict[str, Any]:
    """Stream PORTAL JSON and compute multi-detector interactive series + quality/bottleneck stats."""
    det_to_station: Dict[int, str] = {}
    if detectors_parquet.is_file():
        ddf = pd.read_parquet(detectors_parquet)
        for _, row in ddf.iterrows():
            dk = str(row.get("detector_key", ""))
            sk = row.get("station_key")
            if dk.startswith("portal:detector:") and pd.notna(sk):
                try:
                    det_to_station[int(dk.split(":")[-1])] = str(sk)
                except ValueError:
                    pass

    total_rows = 0
    quality_counts: Counter[str] = Counter()
    det_speed_sum: Dict[str, float] = defaultdict(float)
    det_speed_cnt: Dict[str, int] = defaultdict(int)
    det_cong_cnt: Dict[str, int] = defaultdict(int)
    det_missing_cnt: Dict[str, int] = defaultdict(int)
    det_incomplete_cnt: Dict[str, int] = defaultdict(int)
    det_points: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
    detectors_seen: set[int] = set()
    min_time: str | None = None
    max_time: str | None = None

    for _, raw_slice in iter_portal_raw_rows(json_path):
        if max_rows and total_rows >= max_rows:
            break
        try:
            row = json.loads(raw_slice)
        except Exception:
            quality_counts["malformed_json"] += 1
            continue

        total_rows += 1
        st_time = str(row.get("starttime", ""))[:16].replace("T", " ")
        if st_time:
            if min_time is None or st_time < min_time:
                min_time = st_time
            if max_time is None or st_time > max_time:
                max_time = st_time

        det_id = row.get("detector_id")
        if det_id is None:
            continue
        det_int = int(det_id)
        detectors_seen.add(det_int)
        det_label = det_to_station.get(det_int, f"detector:{det_int}")

        speed = row.get("speed")
        occ = row.get("occupancy")
        vol = row.get("volume")
        cnt = row.get("countreadings")

        if speed is None:
            quality_counts["missing_speed"] += 1
            det_missing_cnt[det_label] += 1
            usable_speed = None
        elif speed < 0:
            quality_counts["invalid_speed_negative"] += 1
            usable_speed = None
        elif speed > 120:
            quality_counts["suspicious_speed_high"] += 1
            usable_speed = None
        else:
            usable_speed = float(speed)

        if occ is None or occ < 0 or occ > 100:
            quality_counts["invalid_occupancy"] += 1
            usable_occ = 0.0
        else:
            usable_occ = float(occ)

        if vol is not None and vol < 0:
            quality_counts["negative_volume"] += 1
        if cnt is not None and cnt < 15:
            quality_counts["incomplete_readings"] += 1
            det_incomplete_cnt[det_label] += 1

        if usable_speed is not None:
            det_speed_sum[det_label] += usable_speed
            det_speed_cnt[det_label] += 1
            if usable_speed < 40.0:
                det_cong_cnt[det_label] += 1
            if len(det_points[det_label]) < 600:
                det_points[det_label].append({
                    "time": st_time,
                    "speed": usable_speed,
                    "occ": usable_occ,
                })

    # Build detector summaries sorted by most congestion (most interesting to inspect first)
    all_detectors = []
    for label, cnt_v in det_speed_cnt.items():
        if cnt_v < 40:
            continue
        mean_sp = det_speed_sum[label] / cnt_v
        cong_pct = 100.0 * det_cong_cnt[label] / cnt_v
        all_detectors.append({
            "id": label,
            "mean_speed": round(mean_sp, 1),
            "samples": cnt_v,
            "congested_intervals": det_cong_cnt[label],
            "congested_pct": round(cong_pct, 1),
            "missing": det_missing_cnt[label],
            "incomplete": det_incomplete_cnt[label],
        })
    all_detectors.sort(key=lambda x: (x["congested_intervals"], -x["mean_speed"]), reverse=True)

    # Compute interactive holdout ML + Persistence series for the top 15 detectors
    detector_series: Dict[str, Any] = {}
    for d in all_detectors[:15]:
        did = d["id"]
        fit = _fit_holdout_series(det_points[did], max_plot=144)
        detector_series[did] = {**d, **fit}

    verified_stations = {det_to_station[d] for d in detectors_seen if d in det_to_station}
    return {
        "meta": {
            "source_file": json_path.name,
            "source_size_mb": round(json_path.stat().st_size / (1024 * 1024), 2),
            "rows_processed": total_rows,
            "replay_start": min_time or "N/A",
            "replay_end": max_time or "N/A",
            "generated_utc": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC"),
            "unique_detectors": len(detectors_seen),
            "verified_stations": len(verified_stations),
            "overall_mean_speed": round(sum(det_speed_sum.values()) / max(sum(det_speed_cnt.values()), 1), 1),
        },
        "quality_counts": dict(quality_counts),
        "bottlenecks": all_detectors[:15],
        "detector_series": detector_series,
    }


def render_html(payload: Dict[str, Any], reports: Dict[str, Any]) -> str:
    data_json = json.dumps({"data": payload, "reports": reports}, ensure_ascii=False)
    meta = payload["meta"]
    return f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8" />
<meta name="viewport" content="width=device-width, initial-scale=1.0" />
<title>FreewayPulse — Interactive Traffic Forecast & Big Data Demo</title>
<script src="https://cdn.plot.ly/plotly-2.35.2.min.js"></script>
<style>
  :root {{
    --bg: #f8fafc;
    --surface: #ffffff;
    --border: #e2e8f0;
    --ink: #0f172a;
    --muted: #475569;
    --subtle: #64748b;
    --blue: #2563eb;
    --green: #15803d;
    --amber: #b45309;
    --red: #b91c1c;
    --blue-soft: #eff6ff;
    --red-soft: #fef2f2;
    --amber-soft: #fffbeb;
    --green-soft: #f0fdf4;
  }}
  * {{ box-sizing: border-box; }}
  body {{
    margin: 0;
    font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, Inter, sans-serif;
    background: var(--bg);
    color: var(--ink);
    line-height: 1.5;
  }}
  header {{
    background: var(--surface);
    border-bottom: 1px solid var(--border);
    padding: 14px 28px;
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    justify-content: space-between;
    gap: 12px;
    position: sticky;
    top: 0;
    z-index: 20;
  }}
  .brand h1 {{ margin: 0; font-size: 18px; font-weight: 700; letter-spacing: -0.01em; }}
  .brand .meta {{ font-size: 12px; color: var(--muted); margin-top: 2px; }}
  .tabs {{ display: flex; gap: 6px; flex-wrap: wrap; }}
  .tab-btn {{
    border: 1px solid var(--border);
    background: var(--surface);
    color: var(--muted);
    padding: 7px 14px;
    border-radius: 8px;
    font-size: 13px;
    font-weight: 600;
    cursor: pointer;
    transition: background 0.12s, color 0.12s, border-color 0.12s;
  }}
  .tab-btn:hover {{ background: var(--bg); color: var(--ink); }}
  .tab-btn.active {{ background: var(--ink); color: #fff; border-color: var(--ink); }}
  main {{ max-width: 1280px; margin: 0 auto; padding: 20px 28px 40px; }}
  .panel {{ display: none; }}
  .panel.active {{ display: block; }}
  .toolbar {{
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    justify-content: space-between;
    gap: 12px;
    background: var(--surface);
    border: 1px solid var(--border);
    border-radius: 10px;
    padding: 12px 16px;
    margin-bottom: 16px;
  }}
  .control-group {{ display: flex; align-items: center; gap: 10px; flex-wrap: wrap; }}
  label {{ font-size: 13px; font-weight: 600; color: var(--muted); }}
  select {{
    padding: 6px 10px;
    border: 1px solid var(--border);
    border-radius: 6px;
    font-size: 13px;
    background: #fff;
    color: var(--ink);
    min-width: 240px;
  }}
  .seg-btn {{
    padding: 5px 10px;
    font-size: 12px;
    font-weight: 600;
    border: 1px solid var(--border);
    background: #fff;
    color: var(--muted);
    border-radius: 6px;
    cursor: pointer;
  }}
  .seg-btn.active {{ background: var(--blue-soft); color: var(--blue); border-color: var(--blue); }}
  .seg-btn:hover {{ border-color: var(--subtle); }}
  .check-label {{ display: inline-flex; align-items: center; gap: 5px; font-size: 12px; font-weight: 500; color: var(--muted); cursor: pointer; }}
  .kpi-row {{
    display: grid;
    grid-template-columns: repeat(auto-fit, minmax(190px, 1fr));
    gap: 12px;
    margin-bottom: 16px;
  }}
  .kpi {{
    background: var(--surface);
    border: 1px solid var(--border);
    border-radius: 10px;
    padding: 14px 16px;
  }}
  .kpi .k-title {{ font-size: 11px; font-weight: 600; text-transform: uppercase; letter-spacing: 0.04em; color: var(--subtle); }}
  .kpi .k-val {{ font-size: 22px; font-weight: 700; margin-top: 4px; }}
  .kpi .k-sub {{ font-size: 12px; color: var(--muted); margin-top: 2px; }}
  .surface {{
    background: var(--surface);
    border: 1px solid var(--border);
    border-radius: 10px;
    padding: 18px 20px;
    margin-bottom: 16px;
  }}
  .surface h2 {{ margin: 0 0 4px; font-size: 15px; font-weight: 700; }}
  .surface .hint {{ font-size: 12px; color: var(--subtle); margin-bottom: 12px; }}
  .two-col {{ display: grid; grid-template-columns: 1.2fr 1fr; gap: 16px; }}
  @media (max-width: 900px) {{ .two-col {{ grid-template-columns: 1fr; }} }}
  table {{ width: 100%; border-collapse: collapse; font-size: 13px; }}
  th, td {{ text-align: left; padding: 9px 10px; border-bottom: 1px solid var(--border); }}
  th {{ font-size: 11px; text-transform: uppercase; letter-spacing: 0.04em; color: var(--subtle); font-weight: 600; }}
  tr.clickable {{ cursor: pointer; }}
  tr.clickable:hover {{ background: var(--blue-soft); }}
  .badge {{ display: inline-block; padding: 2px 8px; border-radius: 999px; font-size: 11px; font-weight: 600; }}
  .b-free {{ background: var(--green-soft); color: var(--green); }}
  .b-mod {{ background: var(--amber-soft); color: var(--amber); }}
  .b-cong {{ background: var(--red-soft); color: var(--red); }}
  .b-blue {{ background: var(--blue-soft); color: var(--blue); }}
  .num {{ font-variant-numeric: tabular-nums; }}
</style>
</head>
<body>
  <header>
    <div class="brand">
      <h1>FreewayPulse — I-205N Traffic Forecast &amp; Big Data Demo</h1>
      <div class="meta">
        Historical Replay: <b>{meta["replay_start"]} → {meta["replay_end"]}</b> &nbsp;|&nbsp;
        Source: {meta["source_file"]} ({meta["source_size_mb"]} MB, {meta["rows_processed"]:,} rows scanned) &nbsp;|&nbsp;
        Demo Time: {meta["generated_utc"]}
      </div>
    </div>
    <nav class="tabs" role="tablist">
      <button class="tab-btn active" data-tab="tab-forecast">1. Forecast Explorer</button>
      <button class="tab-btn" data-tab="tab-bottlenecks">2. Bottlenecks &amp; Quality</button>
      <button class="tab-btn" data-tab="tab-benchmarks">3. Spark &amp; ML Proof (4M Rows)</button>
    </nav>
  </header>

  <main>
    <!-- TAB 1: INTERACTIVE FORECAST EXPLORER -->
    <section id="tab-forecast" class="panel active">
      <div class="toolbar">
        <div class="control-group">
          <label for="detectorSelect">Detector:</label>
          <select id="detectorSelect"></select>
        </div>
        <div class="control-group">
          <button class="seg-btn active" data-range="144">12h (144 pts)</button>
          <button class="seg-btn" data-range="72">6h (72 pts)</button>
          <button class="seg-btn" data-range="36">3h (36 pts)</button>
          <button class="seg-btn" id="resetZoomBtn">Reset Zoom</button>
        </div>
        <div class="control-group">
          <label class="check-label"><input type="checkbox" id="togglePersist" checked /> Persistence Baseline</label>
          <label class="check-label"><input type="checkbox" id="toggleThreshold" checked /> 40 mph Congestion Line</label>
        </div>
      </div>

      <div class="kpi-row" id="detectorKpis"></div>

      <div class="surface">
        <h2 id="forecastTitle">15-Minute Speed Forecast vs Actual</h2>
        <div class="hint">Drag horizontally on the chart to zoom into any congestion drop · Double-click to reset · Hover for exact Actual vs ML vs Persistence values.</div>
        <div id="forecastPlot" style="width:100%; height:430px;"></div>
      </div>
    </section>

    <!-- TAB 2: BOTTLENECKS & DATA QUALITY -->
    <section id="tab-bottlenecks" class="panel">
      <div class="kpi-row">
        <div class="kpi"><div class="k-title">Active Detectors</div><div class="k-val num">{meta["unique_detectors"]}</div><div class="k-sub">Verified stations (d01-v3): {meta["verified_stations"]} (detector-level)</div></div>
        <div class="kpi"><div class="k-title">Mean Usable Speed</div><div class="k-val num">{meta["overall_mean_speed"]} mph</div><div class="k-sub">Filtered to valid 0–120 mph readings</div></div>
        <div class="kpi"><div class="k-title">Missing Speed Rows</div><div class="k-val num">{payload["quality_counts"].get("missing_speed", 0):,}</div><div class="k-sub">Preserved as null (never filled with 0)</div></div>
        <div class="kpi"><div class="k-title">Incomplete Readings (&lt;15)</div><div class="k-val num">{payload["quality_counts"].get("incomplete_readings", 0):,}</div><div class="k-sub">Flagged transparently in quality layer</div></div>
      </div>

      <div class="two-col">
        <div class="surface">
          <h2>Top Bottlenecks (WHERE &amp; HOW LONG)</h2>
          <div class="hint">Click any row to inspect its 15-minute forecast chart in Tab 1.</div>
          <table id="bottleneckTable">
            <thead><tr><th>Detector</th><th>Mean Speed</th><th>&lt;40 mph Intervals</th><th>Congested %</th><th>State</th></tr></thead>
            <tbody></tbody>
          </table>
        </div>
        <div class="surface">
          <h2>Sensor Data Quality Audit</h2>
          <div class="hint">Real defects flagged without deleting raw records.</div>
          <div id="qualityPlot" style="width:100%; height:360px;"></div>
        </div>
      </div>
    </section>

    <!-- TAB 3: SPARK & ML BENCHMARKS -->
    <section id="tab-benchmarks" class="panel">
      <div class="kpi-row" id="benchmarkKpis"></div>
      <div class="two-col">
        <div class="surface">
          <h2 id="mlCompareTitle">Spark MLlib Speed Error Comparison</h2>
          <div class="hint">Lower MAE / RMSE is better. Both MLlib models beat the naive Persistence copy.</div>
          <div id="mlComparePlot" style="width:100%; height:340px;"></div>
        </div>
        <div class="surface">
          <h2>Measured Rubric Evidence (reports/)</h2>
          <div class="hint">Actual outputs generated by Spark Batch, MLlib, Graph &amp; Integration runs.</div>
          <table id="evidenceTable">
            <thead><tr><th>Task</th><th>Measured Result</th><th>Scope</th></tr></thead>
            <tbody></tbody>
          </table>
        </div>
      </div>
    </section>
  </main>

<script>
const APP = {data_json};
const D = APP.data;
const R = APP.reports;

let currentDetector = D.bottlenecks.length ? D.bottlenecks[0].id : null;
let currentRange = 144;

// Tab navigation
document.querySelectorAll('.tab-btn').forEach(btn => {{
  btn.addEventListener('click', () => {{
    document.querySelectorAll('.tab-btn').forEach(b => b.classList.remove('active'));
    document.querySelectorAll('.panel').forEach(p => p.classList.remove('active'));
    btn.classList.add('active');
    document.getElementById(btn.dataset.tab).classList.add('active');
    if (btn.dataset.tab === 'tab-bottlenecks') renderQualityChart();
    if (btn.dataset.tab === 'tab-benchmarks') renderBenchmarks();
    if (btn.dataset.tab === 'tab-forecast') renderForecast();
  }});
}});

// Populate detector dropdown
const sel = document.getElementById('detectorSelect');
Object.keys(D.detector_series).forEach(id => {{
  const item = D.detector_series[id];
  const opt = document.createElement('option');
  opt.value = id;
  opt.textContent = `${{id}} — avg ${{item.mean_speed}} mph (${{item.congested_pct}}% congested)`;
  sel.appendChild(opt);
}});
sel.addEventListener('change', () => {{ currentDetector = sel.value; renderForecast(); }});

// Range buttons
document.querySelectorAll('[data-range]').forEach(btn => {{
  btn.addEventListener('click', () => {{
    document.querySelectorAll('[data-range]').forEach(b => b.classList.remove('active'));
    btn.classList.add('active');
    currentRange = parseInt(btn.dataset.range, 10);
    renderForecast();
  }});
}});
document.getElementById('togglePersist').addEventListener('change', renderForecast);
document.getElementById('toggleThreshold').addEventListener('change', renderForecast);
document.getElementById('resetZoomBtn').addEventListener('click', () => {{
  Plotly.relayout('forecastPlot', {{ 'xaxis.autorange': true, 'yaxis.autorange': true }});
}});

function renderForecast() {{
  if (!currentDetector || !D.detector_series[currentDetector]) return;
  const info = D.detector_series[currentDetector];
  const pts = info.series.slice(-currentRange);

  const delta = (info.ml_mae !== null && info.persist_mae !== null)
    ? (info.persist_mae - info.ml_mae).toFixed(2)
    : null;

  document.getElementById('detectorKpis').innerHTML = `
    <div class="kpi"><div class="k-title">Detector Mean Speed</div><div class="k-val num">${{info.mean_speed}} mph</div><div class="k-sub">${{info.samples.toLocaleString()}} valid 5-min windows</div></div>
    <div class="kpi"><div class="k-title">Congested Time (&lt;40 mph)</div><div class="k-val num">${{info.congested_pct}}%</div><div class="k-sub">${{info.congested_intervals}} congested intervals</div></div>
    <div class="kpi"><div class="k-title">ML Forecast MAE (15m)</div><div class="k-val num" style="color:var(--blue)">${{info.ml_mae ?? 'N/A'}} mph</div><div class="k-sub">vs Persistence: ${{info.persist_mae ?? 'N/A'}} mph ${{delta > 0 ? `(↓ ${{delta}} better)` : ''}}</div></div>
    <div class="kpi"><div class="k-title">Sensor Quality Issues</div><div class="k-val num">${{info.missing}} / ${{info.incomplete}}</div><div class="k-sub">Missing speed / Incomplete (&lt;15)</div></div>
  `;

  document.getElementById('forecastTitle').textContent = `15-Minute Speed Forecast vs Actual — ${{currentDetector}}`;

  const traces = [
    {{
      x: pts.map(p => p.time),
      y: pts.map(p => p.actual),
      name: 'Actual Speed (mph)',
      type: 'scatter',
      mode: 'lines',
      line: {{ color: '#15803d', width: 2.2 }},
      hovertemplate: '<b>%{{x}}</b><br>Actual: %{{y}} mph<extra></extra>'
    }},
    {{
      x: pts.map(p => p.time),
      y: pts.map(p => p.ml),
      name: 'ML Forecast (15m ahead)',
      type: 'scatter',
      mode: 'lines',
      line: {{ color: '#2563eb', width: 2.2 }},
      hovertemplate: 'ML Forecast: %{{y}} mph<extra></extra>'
    }}
  ];

  if (document.getElementById('togglePersist').checked) {{
    traces.push({{
      x: pts.map(p => p.time),
      y: pts.map(p => p.persist),
      name: 'Persistence Baseline (copy t)',
      type: 'scatter',
      mode: 'lines',
      line: {{ color: '#94a3b8', width: 1.5, dash: 'dot' }},
      hovertemplate: 'Persistence: %{{y}} mph<extra></extra>'
    }});
  }}

  const shapes = document.getElementById('toggleThreshold').checked ? [{{
    type: 'line', xref: 'paper', x0: 0, x1: 1, y0: 40, y1: 40,
    line: {{ color: '#dc2626', width: 1.2, dash: 'dash' }}
  }}] : [];

  Plotly.react('forecastPlot', traces, {{
    margin: {{ t: 16, r: 20, b: 48, l: 54 }},
    paper_bgcolor: '#ffffff',
    plot_bgcolor: '#ffffff',
    hovermode: 'x unified',
    legend: {{ orientation: 'h', y: 1.12, x: 0 }},
    xaxis: {{ gridcolor: '#f1f5f9', title: 'Target Time (Historical Replay)' }},
    yaxis: {{ gridcolor: '#f1f5f9', title: 'Speed (mph)', rangemode: 'tozero' }},
    shapes
  }}, {{ responsive: true, displaylogo: false }});
}}

// Populate Bottleneck table (clickable -> jump to Tab 1)
const btBody = document.querySelector('#bottleneckTable tbody');
D.bottlenecks.forEach(row => {{
  const tr = document.createElement('tr');
  tr.className = 'clickable';
  const badgeClass = row.mean_speed < 40 ? 'b-cong' : (row.mean_speed < 55 ? 'b-mod' : 'b-free');
  const badgeText = row.mean_speed < 40 ? 'Congested' : (row.mean_speed < 55 ? 'Moderate' : 'Free');
  tr.innerHTML = `
    <td><b>${{row.id}}</b></td>
    <td class="num">${{row.mean_speed}} mph</td>
    <td class="num">${{row.congested_intervals}}</td>
    <td class="num">${{row.congested_pct}}%</td>
    <td><span class="badge ${{badgeClass}}">${{badgeText}}</span></td>
  `;
  tr.addEventListener('click', () => {{
    if (D.detector_series[row.id]) {{
      currentDetector = row.id;
      sel.value = row.id;
      document.querySelector('[data-tab="tab-forecast"]').click();
    }}
  }});
  btBody.appendChild(tr);
}});

function renderQualityChart() {{
  const keys = Object.keys(D.quality_counts);
  Plotly.react('qualityPlot', [{{
    x: keys,
    y: keys.map(k => D.quality_counts[k]),
    type: 'bar',
    marker: {{ color: '#b45309' }},
    text: keys.map(k => D.quality_counts[k].toLocaleString()),
    textposition: 'auto'
  }}], {{
    margin: {{ t: 12, r: 16, b: 80, l: 56 }},
    paper_bgcolor: '#ffffff',
    plot_bgcolor: '#ffffff',
    yaxis: {{ gridcolor: '#f1f5f9', title: 'Flagged Records' }}
  }}, {{ responsive: true, displaylogo: false }});
}}

function renderBenchmarks() {{
  const a03 = R.A03;
  const e02 = R.E02;
  const a04 = R.A04;
  const i02 = R.I02;

  document.getElementById('benchmarkKpis').innerHTML = `
    <div class="kpi"><div class="k-title">Spark MLlib Train / Test</div><div class="k-val num">${{a03 ? `${{(a03.train_rows/1e6).toFixed(2)}}M / ${{(a03.test_rows/1e3).toFixed(0)}}k` : 'Pending'}}</div><div class="k-sub">Real PORTAL I-205N rows</div></div>
    <div class="kpi"><div class="k-title">Best Speed MAE</div><div class="k-val num" style="color:var(--blue)">${{a03 ? `${{a03.speed_15m['speed-lr'].mae}} mph` : 'Pending'}}</div><div class="k-sub">vs Persistence ${{a03 ? a03.speed_15m['persistence-baseline'].mae : '-'}} mph</div></div>
    <div class="kpi"><div class="k-title">Onset Warning PR-AUC</div><div class="k-val num" style="color:var(--green)">${{a03 ? a03.onset_15m['onset-gbt'].pr_auc : 'Pending'}}</div><div class="k-sub">GBTClassifier (onset_15m)</div></div>
    <div class="kpi"><div class="k-title">Spark Cache Speedup</div><div class="k-val num">${{e02 ? `${{(e02.cache_benchmark.cold_seconds / e02.cache_benchmark.warm_seconds).toFixed(1)}}x` : 'Pending'}}</div><div class="k-sub">${{e02 ? `${{e02.cache_benchmark.cold_seconds}}s → ${{e02.cache_benchmark.warm_seconds}}s` : ''}}</div></div>
  `;

  if (a03) {{
    const titleEl = document.getElementById('mlCompareTitle');
    if (titleEl && a03.test_rows) {{
      titleEl.textContent = `Spark MLlib Speed Error Comparison (${{a03.test_rows.toLocaleString()}} Test Rows)`;
    }}
    const models = ['Persistence (copy)', 'Spark MLlib LR', 'Spark MLlib GBT'];
    const maes = [a03.speed_15m['persistence-baseline'].mae, a03.speed_15m['speed-lr'].mae, a03.speed_15m['speed-gbt'].mae];
    const rmses = [a03.speed_15m['persistence-baseline'].rmse, a03.speed_15m['speed-lr'].rmse, a03.speed_15m['speed-gbt'].rmse];
    Plotly.react('mlComparePlot', [
      {{ x: models, y: maes, name: 'MAE (mph)', type: 'bar', marker: {{ color: '#2563eb' }}, text: maes, textposition: 'auto' }},
      {{ x: models, y: rmses, name: 'RMSE (mph)', type: 'bar', marker: {{ color: '#64748b' }}, text: rmses, textposition: 'auto' }}
    ], {{
      barmode: 'group',
      margin: {{ t: 16, r: 16, b: 44, l: 50 }},
      paper_bgcolor: '#ffffff',
      plot_bgcolor: '#ffffff',
      legend: {{ orientation: 'h', y: 1.12 }},
      yaxis: {{ gridcolor: '#f1f5f9', title: 'Error (mph, lower is better)' }}
    }}, {{ responsive: true, displaylogo: false }});
  }}

  const tbody = document.querySelector('#evidenceTable tbody');
  tbody.innerHTML = '';
  const e01 = R.E01;
  const p03k = R.P03_K8S;
  const e03k = R.E03_K8S;
  const testScope = a03 && a03.test_rows ? `${{a03.test_rows.toLocaleString()}} test` : '-';
  const e02RowsScope = e02 && e02.broadcast_join ? `${{e02.broadcast_join.rows.toLocaleString()}} rows` : '-';
  const rows = [
    ['E01 · Data Quality', e01 ? `P=${{e01.flag_precision}}, R=${{e01.flag_recall}}, CF MAE=${{e01.carry_forward_mae}} mph (low-speed ${{e01.carry_forward_low_speed_mae}} mph)` : 'Not run', e01 ? `${{e01.sample_count.toLocaleString()}} rows` : '-'],
    ['E02 · Spark Join', e02 ? `Broadcast ${{e02.broadcast_join.seconds}}s vs Sort-Merge ${{e02.sort_merge_join.seconds}}s` : 'Not run', e02RowsScope],
    ['E02 · Spark Cache', e02 ? `Cold ${{e02.cache_benchmark.cold_seconds}}s → Warm ${{e02.cache_benchmark.warm_seconds}}s` : 'Not run', e02RowsScope],
    ['A03 · Speed MLlib', a03 ? `LR MAE=${{a03.speed_15m['speed-lr'].mae}}, GBT MAE=${{a03.speed_15m['speed-gbt'].mae}} (Baseline ${{a03.speed_15m['persistence-baseline'].mae}})` : 'Not run', testScope],
    ['A03 · Onset MLlib', a03 ? `GBT PR-AUC=${{a03.onset_15m['onset-gbt'].pr_auc}}, LR PR-AUC=${{a03.onset_15m['onset-lr'].pr_auc}}` : 'Not run', testScope],
    ['A04 · Graph', a04 ? `${{a04.vertices}} vertices, ${{a04.edges}} edges, ${{a04.connected_components}} components` : 'Not run', 'PeMS Alt B'],
    ['I02 · E2E Slice', i02 ? `${{i02.passed_checks}}/${{i02.total_checks}} oracle checks passed` : 'Not run', 'portal_v1'],
    ['P03 · K8s Backup/Restore', p03k ? `Export ${{p03k.mongodump_hdfs_export_seconds}}s, Restore ${{p03k.restore_seconds}}s, Auth denied=${{p03k.unauthenticated_read_denied}}` : 'Not run', 'local-k8s'],
    ['E03 · K8s Crash Retry', e03k ? `Exit ${{e03k.exit_code_before_restart}} recovered in ${{e03k.job_elapsed_seconds}}s, duplicates=${{e03k.duplicates}}` : 'Not run', 'local-k8s']
  ];
  rows.forEach(([t, res, sc]) => {{
    const tr = document.createElement('tr');
    tr.innerHTML = `<td><b>${{t}}</b></td><td>${{res}}</td><td><span class="badge b-blue">${{sc}}</span></td>`;
    tbody.appendChild(tr);
  }});
}}

renderForecast();
</script>
</body>
</html>
"""


def main() -> None:
    parser = argparse.ArgumentParser(description="Build clean interactive HTML demo dashboard")
    parser.add_argument(
        "--portal-json",
        type=Path,
        default=ROOT / "data/portal/portal_data/I205N_2025-06_to_2025-11_5min.json",
    )
    parser.add_argument(
        "--detectors",
        type=Path,
        default=ROOT / "data/portal/portal_d01_root/portal-2026-jun-nov/metadata/version=d01-v3/detectors.parquet",
    )
    parser.add_argument("--max-rows", type=int, default=200_000, help="Rows to stream (0 = full 847MB file)")
    parser.add_argument("--output", type=Path, default=ROOT / "reports/I03/demo_dashboard.html")
    args = parser.parse_args()

    if not args.portal_json.is_file():
        raise FileNotFoundError(f"PORTAL JSON not found: {args.portal_json}")

    payload = build_demo_payload(args.portal_json, args.detectors, max_rows=args.max_rows)
    reports = {
        "E01": _load_json_if_exists(ROOT / "reports/E01/results.json"),
        "E02": _load_json_if_exists(ROOT / "reports/E02/spark_results.json"),
        "A03": _load_json_if_exists(ROOT / "reports/A03/mllib_results.json"),
        "A04": _load_json_if_exists(ROOT / "reports/A04/graphframes_results.json"),
        "I02": _load_json_if_exists(ROOT / "reports/I02/results.json"),
        "P03_K8S": _load_json_if_exists(ROOT / "reports/P03/local-k8s/results.json"),
        "E03_K8S": _load_json_if_exists(ROOT / "reports/E03/local-k8s/results.json"),
    }
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(render_html(payload, reports), encoding="utf-8")
    print(json.dumps({"html": str(args.output), "rows_processed": payload["meta"]["rows_processed"], "detectors_in_dropdown": len(payload["detector_series"])}))


if __name__ == "__main__":
    main()
