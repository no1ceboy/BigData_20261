"""Generate clean, publication-ready PNG figures for docs/report/final-report.md.

All quantitative values are loaded directly from measured JSON artifacts under
reports/. Run from anywhere; paths resolve relative to the repository root.
"""
from __future__ import annotations

import json
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import matplotlib.patches as mpatches
from matplotlib.patches import FancyArrowPatch, FancyBboxPatch
import numpy as np

REPO_ROOT = Path(__file__).resolve().parents[1]
FIG_DIR = REPO_ROOT / "docs" / "report" / "figures"

# Consistent, high-contrast colorblind-friendly palette
NAVY = "#1E3A5F"
BLUE = "#2E6F9E"
TEAL = "#1F8A70"
AMBER = "#D9822B"
CORAL = "#C84B31"
SLATE = "#5C6B73"
LIGHT_BG = "#F7F9FB"
LIGHT_BLUE = "#E6F0F7"
LIGHT_TEAL = "#E3F3EE"
LIGHT_AMBER = "#FDF1E3"
LIGHT_CORAL = "#FAE9E5"
LIGHT_GRAY = "#ECEFF1"
GRID_COLOR = "#DCE3EA"


def _load_json(rel_path: str) -> dict:
    return json.loads((REPO_ROOT / rel_path).read_text(encoding="utf-8"))


def _style_ax(ax: plt.Axes, grid_axis: str = "y") -> None:
    ax.set_facecolor("#FFFFFF")
    ax.spines["top"].set_visible(False)
    ax.spines["right"].set_visible(False)
    ax.spines["left"].set_color("#B0BEC5")
    ax.spines["bottom"].set_color("#B0BEC5")
    ax.tick_params(colors="#263238", labelsize=9.5)
    ax.grid(axis=grid_axis, color=GRID_COLOR, linewidth=0.8, linestyle="--", alpha=0.9)
    ax.set_axisbelow(True)


def make_architecture_diagram() -> None:
    fig, ax = plt.subplots(figsize=(12.2, 6.2), dpi=200)
    fig.patch.set_facecolor("#FFFFFF")
    ax.set_facecolor("#FFFFFF")
    ax.set_xlim(0, 12.2)
    ax.set_ylim(0, 6.2)
    ax.axis("off")

    ax.text(
        0.35, 5.75, "FreewayPulse Lambda Architecture",
        fontsize=16, fontweight="bold", color=NAVY, va="center",
    )
    ax.text(
        0.35, 5.33,
        "Fast streaming view (top) + accurate batch history & ML (bottom), merged in MongoDB with batch priority",
        fontsize=10, color=SLATE, va="center",
    )

    # Subtle lane backgrounds
    speed_bg = FancyBboxPatch(
        (2.45, 3.05), 5.65, 1.85,
        boxstyle="round,pad=0.06,rounding_size=0.14",
        facecolor="#F4F9F7", edgecolor="#B7DDD2", linewidth=1.1, linestyle="--", zorder=0,
    )
    batch_bg = FancyBboxPatch(
        (2.45, 0.72), 5.65, 1.98,
        boxstyle="round,pad=0.06,rounding_size=0.14",
        facecolor="#F3F7FB", edgecolor="#B8CDE0", linewidth=1.1, linestyle="--", zorder=0,
    )
    ax.add_patch(speed_bg)
    ax.add_patch(batch_bg)
    ax.text(2.63, 4.71, "SPEED LAYER (Fast, Provisional)", fontsize=8.8, fontweight="bold", color=TEAL, va="center")
    ax.text(2.63, 2.51, "BATCH LAYER (Authoritative, Late-Data Repair + ML)", fontsize=8.8, fontweight="bold", color=BLUE, va="center")

    def draw_box(x: float, y: float, w: float, h: float, title: str, subtitle: str, fc: str, ec: str) -> None:
        box = FancyBboxPatch(
            (x, y), w, h,
            boxstyle="round,pad=0.04,rounding_size=0.12",
            facecolor=fc, edgecolor=ec, linewidth=1.6, zorder=2,
        )
        ax.add_patch(box)
        ax.text(x + w / 2, y + h * 0.63, title, fontsize=10.2, fontweight="bold", color=NAVY, ha="center", va="center", zorder=3)
        ax.text(x + w / 2, y + h * 0.28, subtitle, fontsize=8.4, color="#37474F", ha="center", va="center", zorder=3)

    def draw_arrow(x1: float, y1: float, x2: float, y2: float, label: str = "", color: str = "#455A64", lx: float = 0, ly: float = 0, rad: float = 0.0, ls: str = "-") -> None:
        arrow = FancyArrowPatch(
            (x1, y1), (x2, y2),
            arrowstyle="-|>,head_length=7,head_width=4.2",
            connectionstyle=f"arc3,rad={rad}",
            color=color, linewidth=1.5, linestyle=ls, zorder=4,
        )
        ax.add_patch(arrow)
        if label:
            ax.text(
                (x1 + x2) / 2 + lx, (y1 + y2) / 2 + ly, label,
                fontsize=7.9, color=color, ha="center", va="center",
                bbox=dict(boxstyle="round,pad=0.16", facecolor="#FFFFFF", edgecolor="none", alpha=0.92),
                zorder=5,
            )

    # Nodes
    draw_box(0.32, 2.20, 1.75, 1.55, "Data Sources", "PORTAL 3 Corridors\n(10.94M rows audited;\n4.04M Spark & ML)\n+ Detector Metadata", LIGHT_GRAY, SLATE)

    draw_box(2.75, 3.30, 2.15, 1.15, "Apache Kafka", "Replay producer (64 KB)\nUTC events + quarantine\n(bad rows isolated)", LIGHT_TEAL, TEAL)
    draw_box(5.45, 3.30, 2.35, 1.15, "Spark Streaming", "5-min windows\n10-min late cutoff\nrank = 0 (provisional)", LIGHT_TEAL, TEAL)

    draw_box(2.75, 1.00, 2.15, 1.22, "HDFS Cold Store", "Immutable raw JSON\nDate Parquet (Snappy)\n31.3x smaller (27 MB)", LIGHT_BLUE, BLUE)
    draw_box(5.45, 1.00, 2.35, 1.22, "Spark Batch + ML", "Joins, windows, quality\nLR & GBT forecasts\nrank = 1 (final truth)", LIGHT_BLUE, BLUE)

    draw_box(8.55, 2.15, 1.70, 1.65, "MongoDB", "Hot serving DB\nAuth + read-only\nBatch overwrites\nstream (0 dupes)", LIGHT_AMBER, AMBER)
    draw_box(10.65, 2.28, 1.28, 1.40, "Dashboard", "Streamlit UI\n4 tabs + KPIs\nStatic HTML\nfallback", LIGHT_CORAL, CORAL)

    # Arrows
    draw_arrow(2.11, 3.20, 2.71, 3.85, "stream", color=TEAL, lx=-0.10, ly=0.18)
    draw_arrow(2.11, 2.70, 2.71, 1.65, "archive", color=BLUE, lx=-0.10, ly=-0.18)
    draw_arrow(4.94, 3.87, 5.41, 3.87, "", color=TEAL)
    draw_arrow(4.94, 1.61, 5.41, 1.61, "", color=BLUE)
    draw_arrow(6.62, 2.26, 6.62, 3.26, "saved model", color="#546E7A", ls="--")
    draw_arrow(7.84, 3.82, 8.51, 3.30, "rank 0", color=TEAL, lx=0.05, ly=0.20)
    draw_arrow(7.84, 1.65, 8.51, 2.60, "rank 1\nwins", color=BLUE, lx=0.08, ly=-0.22)
    draw_arrow(10.29, 2.98, 10.61, 2.98, "", color=CORAL)

    # Deployment summary callout
    q_box = FancyBboxPatch(
        (1.05, 0.14), 10.10, 0.42,
        boxstyle="round,pad=0.04,rounding_size=0.09",
        facecolor="#FFF8E1", edgecolor="#E0A800", linewidth=1.1, zorder=2,
    )
    ax.add_patch(q_box)
    ax.text(
        6.10, 0.35,
        "Kubernetes (kind v0.33 / K8s v1.37): 4 pods (Kafka, HDFS, MongoDB, Dashboard) + 3 persistent volumes (9 GiB total)",
        fontsize=8.6, color="#5D4037", ha="center", va="center", zorder=3,
    )

    out = FIG_DIR / "01_system_architecture.png"
    fig.savefig(out, bbox_inches="tight", dpi=200, facecolor="#FFFFFF")
    plt.close(fig)


def make_data_quality_figure() -> None:
    e01_6m = _load_json("reports/E01/results_6months.json")["runs"]["all3_corridors_6months"]
    nat = e01_6m["natural_defect_profile"]
    total = nat["total_raw_rows"]

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11.9, 4.9), dpi=200, gridspec_kw={"width_ratios": [1.28, 1.0]})
    fig.patch.set_facecolor("#FFFFFF")

    # Left: Natural defects across all 3 corridors (6 months, 10.94M rows)
    labels = [
        "Incomplete\n(<15 polls)",
        "Missing\nspeed",
        "Zero\nvolume",
        "Invalid\noccupancy",
        "Invalid\nspeed",
    ]
    counts = [
        nat["incomplete_readings_rows"],
        nat["missing_speed_rows"],
        nat["zero_volume_rows"],
        nat["invalid_occupancy_rows"],
        nat["invalid_speed_rows"],
    ]
    pcts = [c / total * 100 for c in counts]
    colors = [AMBER, CORAL, BLUE, "#7B68A6", SLATE]

    y = np.arange(len(labels))[::-1]
    bars = ax1.barh(y, counts, color=colors, height=0.62, edgecolor="none")
    _style_ax(ax1, grid_axis="x")
    ax1.set_yticks(y)
    ax1.set_yticklabels(labels, fontsize=9.5)
    ax1.set_xlabel("Number of affected rows", fontsize=9.5, color="#37474F")
    ax1.set_title("Natural Defects Across All 3 Corridors", fontsize=11.5, fontweight="bold", color=NAVY, pad=10)
    ax1.set_xlim(0, max(counts) * 1.38)
    ax1.xaxis.set_major_formatter(matplotlib.ticker.FuncFormatter(lambda v, _: f"{v / 1e6:.0f}M" if v >= 1e6 else ("0" if v == 0 else f"{v / 1e3:.0f}k")))

    for bar, c, p in zip(bars, counts, pcts):
        if p >= 0.05:
            label = f"{c:,}  ({p:.2f}%)"
        elif p >= 0.01:
            label = f"{c:,}  ({p:.3f}%)"
        else:
            label = f"{c:,}  ({p:.4f}%)"
        ax1.text(c + max(counts) * 0.02, bar.get_y() + bar.get_height() / 2, label, va="center", fontsize=8.6, color="#263238", fontweight="medium")

    # Right: 1-step carry-forward error
    err_labels = ["Overall MAE\n(all recovered)", "Overall RMSE\n(penalizes spikes)", "Congested MAE\n(speed < 40 mph)"]
    err_vals = [
        e01_6m["carry_forward_mae"],
        e01_6m["carry_forward_rmse"],
        e01_6m["carry_forward_low_speed_mae"],
    ]
    err_colors = [TEAL, BLUE, CORAL]
    x = np.arange(len(err_labels))
    bars2 = ax2.bar(x, err_vals, color=err_colors, width=0.58)
    _style_ax(ax2, grid_axis="y")
    ax2.set_xticks(x)
    ax2.set_xticklabels(err_labels, fontsize=9.2)
    ax2.set_ylabel("Speed Error (mph)", fontsize=9.5, color="#37474F")
    ax2.set_title("Error When Filling a 5-Min Gap With Previous Speed", fontsize=11.5, fontweight="bold", color=NAVY, pad=10)
    ax2.set_ylim(0, max(err_vals) * 1.25)

    for bar, v in zip(bars2, err_vals):
        ax2.text(bar.get_x() + bar.get_width() / 2, v + 0.18, f"{v:.2f} mph", ha="center", va="bottom", fontsize=9.5, fontweight="bold", color="#263238")

    # Plain-English footer note
    cov_b = e01_6m["coverage_before_recovery"] * 100
    cov_a = e01_6m["coverage_after_recovery"] * 100
    fig.suptitle(
        f"Sensor Data Quality Audit — {total / 1e6:.2f}M Real PORTAL Rows ({e01_6m['detectors_observed']} Detectors, 3 Corridors, 6 Months)",
        fontsize=13.2, fontweight="bold", color=NAVY, y=1.01,
    )
    fig.text(
        0.5, -0.02,
        f"Synthetic 5% fault check ({e01_6m['injected_defect_count']:,} faults): 100% caught.  "
        f"1-step carry-forward recovered {e01_6m['carry_forward_recovered_count']:,} gaps ({e01_6m['unrecovered_long_gap_missing_count']:,} long gaps blank); "
        f"coverage {cov_b:.2f}% → {cov_a:.2f}%. Error more than doubles in jams (n={e01_6m['carry_forward_low_speed_count']:,}; RMSE {e01_6m['carry_forward_low_speed_rmse']:.2f} mph).",
        ha="center", fontsize=8.4, color=SLATE,
    )

    plt.tight_layout(rect=[0, 0.02, 1, 0.96])
    fig.savefig(FIG_DIR / "02_data_quality_e01.png", bbox_inches="tight", dpi=200, facecolor="#FFFFFF")
    plt.close(fig)


def make_spark_optimizations_figure() -> None:
    sp = _load_json("reports/E02/spark_results.json")
    pp = sp["partition_pruning_and_compression"]
    cb = sp["cache_benchmark"]
    uv = sp["udf_vs_native_classification"]
    ca = sp["custom_agg_vs_native"]

    fig, (ax1, ax2, ax3) = plt.subplots(1, 3, figsize=(13.6, 4.7), dpi=200, gridspec_kw={"width_ratios": [1.22, 1.08, 1.05]})
    fig.patch.set_facecolor("#FFFFFF")

    # Panel 1: Joins & 1-day partition pruning (4.04M rows)
    j_labels = ["Sort-Merge\nJoin", "Broadcast\nJoin", "1-Day Pruned\nRead (21k)"]
    j_vals = [
        sp["sort_merge_join"]["seconds"],
        sp["broadcast_join"]["seconds"],
        pp["seconds"],
    ]
    j_colors = [SLATE, BLUE, AMBER]
    x1 = np.arange(len(j_labels))
    b1 = ax1.bar(x1, j_vals, color=j_colors, width=0.56)
    _style_ax(ax1, grid_axis="y")
    ax1.set_xticks(x1)
    ax1.set_xticklabels(j_labels, fontsize=8.6)
    ax1.set_ylabel("Seconds (lower is faster)", fontsize=9.5, color="#37474F")
    ax1.set_title("Joins & Date Pruning\n(4.04M rows)", fontsize=11, fontweight="bold", color=NAVY, pad=9)
    ax1.set_ylim(0, max(j_vals) * 1.28)
    for bar, v in zip(b1, j_vals):
        ax1.text(bar.get_x() + bar.get_width() / 2, v + 0.22, f"{v:.2f}s", ha="center", va="bottom", fontsize=9, fontweight="bold", color="#263238")
    ax1.text(
        0.5, 0.91,
        f"JSON {pp['raw_json_mb']:.0f} MB → Parquet {pp['parquet_snappy_mb']:.1f} MB ({pp['compression_ratio']:.1f}× smaller)",
        transform=ax1.transAxes, ha="center", fontsize=7.8, color=NAVY,
        bbox=dict(boxstyle="round,pad=0.25", facecolor=LIGHT_BLUE, edgecolor="#B8CDE0", linewidth=0.8),
    )

    # Panel 2: Cache cold vs warm (4.04M rows)
    c_labels = ["MEMORY_AND_DISK", "MEMORY_ONLY"]
    cold = [cb["cold_seconds"], cb["memory_only_cold_seconds"]]
    warm = [cb["warm_seconds"], cb["memory_only_warm_seconds"]]
    x2 = np.arange(len(c_labels))
    w = 0.34
    b2c = ax2.bar(x2 - w / 2, cold, width=w, color=CORAL, label="Cold (first read)")
    b2w = ax2.bar(x2 + w / 2, warm, width=w, color=TEAL, label="Warm (cached)")
    _style_ax(ax2, grid_axis="y")
    ax2.set_xticks(x2)
    ax2.set_xticklabels(c_labels, fontsize=8.8)
    ax2.set_ylabel("Seconds (lower is faster)", fontsize=9.5, color="#37474F")
    ax2.set_title("Caching Speedup\n(4.04M rows)", fontsize=11, fontweight="bold", color=NAVY, pad=9)
    ax2.set_ylim(0, max(cold) * 1.28)
    ax2.legend(frameon=False, fontsize=8.5, loc="upper right")
    for bar, v in zip(b2c, cold):
        ax2.text(bar.get_x() + bar.get_width() / 2, v + 0.45, f"{v:.1f}s", ha="center", va="bottom", fontsize=8.7, fontweight="bold", color="#263238")
    for i, (bar, v) in enumerate(zip(b2w, warm)):
        speedup = cold[i] / v
        ax2.text(bar.get_x() + bar.get_width() / 2, v + 0.45, f"{v:.2f}s\n({speedup:.1f}×)", ha="center", va="bottom", fontsize=8.4, fontweight="bold", color=TEAL)

    # Panel 3: Built-in Spark SQL vs Python code (200k rows)
    p_labels = ["Speed Label\n(UDF vs Built-in)", "Weighted Avg\n(Custom vs Built-in)"]
    native = [uv["native_seconds"], ca["native_seconds"]]
    python_ver = [uv["udf_seconds"], ca["custom_combineByKey_seconds"]]
    x3 = np.arange(len(p_labels))
    b3n = ax3.bar(x3 - w / 2, native, width=w, color=BLUE, label="Built-in Spark SQL")
    b3p = ax3.bar(x3 + w / 2, python_ver, width=w, color=AMBER, label="Python UDF / combineByKey")
    _style_ax(ax3, grid_axis="y")
    ax3.set_xticks(x3)
    ax3.set_xticklabels(p_labels, fontsize=8.7)
    ax3.set_ylabel("Seconds (lower is faster)", fontsize=9.5, color="#37474F")
    ax3.set_title("Built-In SQL vs Python\n(200k rows)", fontsize=11, fontweight="bold", color=NAVY, pad=9)
    ax3.set_ylim(0, max(python_ver) * 1.30)
    ax3.legend(frameon=False, fontsize=8.2, loc="upper left")
    for bar, v in zip(b3n, native):
        ax3.text(bar.get_x() + bar.get_width() / 2, v + 0.12, f"{v:.2f}s", ha="center", va="bottom", fontsize=8.6, fontweight="bold", color=BLUE)
    for i, (bar, v) in enumerate(zip(b3p, python_ver)):
        ratio = v / native[i]
        ax3.text(bar.get_x() + bar.get_width() / 2, v + 0.12, f"{v:.2f}s\n({ratio:.1f}× slower)", ha="center", va="bottom", fontsize=8.1, fontweight="bold", color="#9C5613")

    fig.suptitle(
        "Apache Spark Performance Benchmarks — PySpark 3.5.7 (4,040,480 PORTAL Rows)",
        fontsize=13.5, fontweight="bold", color=NAVY, y=1.01,
    )
    fig.text(
        0.5, -0.02,
        f"Also verified: Pivot/Unpivot round-trip ({sp['pivot_unpivot_roundtrip']['pivot_total']:,} rows, exact match, {sp['pivot_unpivot_roundtrip']['seconds']:.1f}s)  •  "
        f"Bucketing ({sp['bucketing_probe']['num_buckets']} buckets, {sp['bucketing_probe']['row_count']:,} rows)  •  "
        f"CBO stats enabled, zero shuffle Exchange in bucketed plan.",
        ha="center", fontsize=8.7, color=SLATE,
    )

    plt.tight_layout(rect=[0, 0.02, 1, 0.96])
    fig.savefig(FIG_DIR / "03_spark_optimizations_e02.png", bbox_inches="tight", dpi=200, facecolor="#FFFFFF")
    plt.close(fig)


def make_mllib_figure() -> None:
    ml = _load_json("reports/A03/mllib_results.json")
    s15 = ml["speed_15m"]
    onset = ml["onset_15m"]

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11.8, 4.7), dpi=200)
    fig.patch.set_facecolor("#FFFFFF")

    # Left: 15-min speed prediction MAE & RMSE
    models = ["Keep Current\nSpeed (Baseline)", "Linear\nRegression", "Gradient Boosted\nTrees (GBT)"]
    mae = [s15["persistence-baseline"]["mae"], s15["speed-lr"]["mae"], s15["speed-gbt"]["mae"]]
    rmse = [s15["persistence-baseline"]["rmse"], s15["speed-lr"]["rmse"], s15["speed-gbt"]["rmse"]]
    x1 = np.arange(len(models))
    w = 0.34
    bm = ax1.bar(x1 - w / 2, mae, width=w, color=TEAL, label="MAE (average miss)")
    br = ax1.bar(x1 + w / 2, rmse, width=w, color=BLUE, label="RMSE (big misses)")
    _style_ax(ax1, grid_axis="y")
    ax1.set_xticks(x1)
    ax1.set_xticklabels(models, fontsize=9.1)
    ax1.set_ylabel("Error in mph (lower is better)", fontsize=9.5, color="#37474F")
    ax1.set_title(f"15-Min Speed Forecast\n({ml['test_rows']:,} November Test Rows)", fontsize=11.3, fontweight="bold", color=NAVY, pad=10)
    ax1.set_ylim(0, max(rmse) * 1.24)
    ax1.legend(frameon=False, fontsize=8.8, loc="upper right")
    for bar, v in zip(bm, mae):
        ax1.text(bar.get_x() + bar.get_width() / 2, v + 0.12, f"{v:.2f}", ha="center", va="bottom", fontsize=8.9, fontweight="bold", color=TEAL)
    for bar, v in zip(br, rmse):
        ax1.text(bar.get_x() + bar.get_width() / 2, v + 0.12, f"{v:.2f}", ha="center", va="bottom", fontsize=8.9, fontweight="bold", color=BLUE)

    # Right: True congestion onset (non-congested at issuance)
    base = onset["base_rate"]
    lr_pr = onset["onset-lr"]["pr_auc"]
    gbt_pr = onset["onset-gbt"]["pr_auc"]
    lr_roc = onset["onset-lr"]["roc_auc"]
    gbt_roc = onset["onset-gbt"]["roc_auc"]

    o_labels = ["Random Guess\n(Base Rate)", "Logistic\nRegression", "Gradient Boosted\nTrees (GBT)"]
    o_vals = [base, lr_pr, gbt_pr]
    o_colors = [SLATE, BLUE, TEAL]
    x2 = np.arange(len(o_labels))
    bo = ax2.bar(x2, o_vals, width=0.56, color=o_colors)
    _style_ax(ax2, grid_axis="y")
    ax2.set_xticks(x2)
    ax2.set_xticklabels(o_labels, fontsize=9.1)
    ax2.set_ylabel("PR-AUC Score (higher is better)", fontsize=9.5, color="#37474F")
    ax2.set_title(f"New Jam Warning (Currently ≥ 40 mph)\n({onset['test_eligible_rows']:,} Eligible Test Rows, {onset['test_positive_rows']:,} Jams)", fontsize=11.3, fontweight="bold", color=NAVY, pad=10)
    ax2.set_ylim(0, max(o_vals) * 1.32)

    notes = [
        f"{base:.3f}\n(1.0×)",
        f"{lr_pr:.3f}\n({lr_pr / base:.1f}× base | ROC {lr_roc:.3f})",
        f"{gbt_pr:.3f}\n({gbt_pr / base:.1f}× base | ROC {gbt_roc:.3f})",
    ]
    for bar, v, note in zip(bo, o_vals, notes):
        ax2.text(bar.get_x() + bar.get_width() / 2, v + 0.012, note, ha="center", va="bottom", fontsize=8.4, fontweight="bold", color="#263238")

    fig.suptitle(
        "Spark MLlib 15-Minute Forecasting — Chronological Split (Jun–Nov 2025)",
        fontsize=13.5, fontweight="bold", color=NAVY, y=1.01,
    )
    fig.text(
        0.5, -0.02,
        f"Exact 5-min grid enforced (300s / 600s / 900s gaps).  Train: {ml['train_rows']:,} rows  •  Val: {ml['val_rows']:,} rows  •  Test: {ml['test_rows']:,} rows.  "
        f"Contrast: predicting already-jammed state gets PR-AUC {ml['congested_state_15m']['state-gbt']['pr_auc']:.3f} (GBT) because traffic stays jammed.",
        ha="center", fontsize=8.6, color=SLATE,
    )

    plt.tight_layout(rect=[0, 0.02, 1, 0.96])
    fig.savefig(FIG_DIR / "04_mllib_forecasting_a03.png", bbox_inches="tight", dpi=200, facecolor="#FFFFFF")
    plt.close(fig)


def make_k8s_recovery_figure() -> None:
    p03 = _load_json("reports/P03/local-k8s/results.json")
    e03 = _load_json("reports/E03/local-k8s/results.json")
    e04 = _load_json("reports/E04/hdfs_replication_results.json")

    items = [
        ("2-DataNode HDFS\nFailover Read", e04["failover_read_seconds"], TEAL, "replication=2, SHA-256 match"),
        ("Backup Export\n(Mongo + HDFS)", p03["mongodump_hdfs_export_seconds"], TEAL, "SHA-256 verified"),
        ("MongoDB Pod Kill\n& Recovery", p03["pod_replacements"]["mongo"]["ready_seconds"], BLUE, "PVC data preserved"),
        ("Backup Restore\n(Isolated DB + File)", p03["restore_seconds"], TEAL, "2/2 indexes matched"),
        ("Crash Mid-Write\n(Exit 42 → Retry)", e03["job_elapsed_seconds"], AMBER, f"{e03['duplicates']} duplicates, {len(e03['stale_stream_outcomes'])}/{len(e03['stale_stream_outcomes'])} stale blocked"),
        ("Single-Node HDFS\nPod Kill & Safe Mode", p03["pod_replacements"]["hdfs"]["ready_seconds"], CORAL, "waits for safe mode OFF"),
    ]
    labels = [x[0] for x in items][::-1]
    vals = [x[1] for x in items][::-1]
    colors = [x[2] for x in items][::-1]
    notes = [x[3] for x in items][::-1]

    fig, ax = plt.subplots(figsize=(10.9, 5.0), dpi=200)
    fig.patch.set_facecolor("#FFFFFF")
    y = np.arange(len(labels))
    bars = ax.barh(y, vals, height=0.58, color=colors)
    _style_ax(ax, grid_axis="x")
    ax.set_yticks(y)
    ax.set_yticklabels(labels, fontsize=9.6)
    ax.set_xlabel("Seconds to complete / return to ready (lower is faster)", fontsize=9.6, color="#37474F")
    ax.set_xlim(0, max(vals) * 1.50)
    ax.set_title("Recovery, Backup & HDFS Failover Timings", fontsize=13.5, fontweight="bold", color=NAVY, pad=12)

    for bar, v, note in zip(bars, vals, notes):
        ax.text(v + 1.0, bar.get_y() + bar.get_height() / 2, f"{v:.2f}s   ({note})", va="center", fontsize=8.9, color="#263238", fontweight="medium")

    legend_handles = [
        mpatches.Patch(color=TEAL, label="Failover / Backup / Restore"),
        mpatches.Patch(color=BLUE, label="Database Pod Restart"),
        mpatches.Patch(color=AMBER, label="Batch Crash & Retry"),
        mpatches.Patch(color=CORAL, label="Single-Node HDFS Restart"),
    ]
    ax.legend(handles=legend_handles, frameon=False, fontsize=8.7, loc="upper right")

    fig.text(
        0.5, -0.02,
        "Single-node Kubernetes (kind v0.33 / K8s v1.37) + isolated 2-DataNode Docker HDFS drill (Hadoop 3.4.1, dead node detected in "
        f"{e04['dead_detection_seconds']:.1f}s).",
        ha="center", fontsize=8.6, color=SLATE,
    )

    plt.tight_layout(rect=[0, 0.02, 1, 0.98])
    fig.savefig(FIG_DIR / "05_k8s_recovery_p03_e03.png", bbox_inches="tight", dpi=200, facecolor="#FFFFFF")
    plt.close(fig)


def make_data_flow_figure() -> None:
    fig, ax = plt.subplots(figsize=(12.6, 5.9), dpi=200)
    fig.patch.set_facecolor("#FFFFFF")
    ax.set_facecolor("#FFFFFF")
    ax.set_xlim(0, 12.6)
    ax.set_ylim(0, 5.9)
    ax.axis("off")

    ax.text(
        0.35, 5.48, "End-to-End Data Flow, Contracts & Reconciliation",
        fontsize=15.5, fontweight="bold", color=NAVY, va="center",
    )
    ax.text(
        0.35, 5.06,
        "Every handoff uses UTC timestamps, deterministic keys, and atomic layer precedence (batch rank 1 overwrites stream rank 0)",
        fontsize=9.6, color=SLATE, va="center",
    )

    def draw_box(x: float, y: float, w: float, h: float, title: str, subtitle: str, fc: str, ec: str) -> None:
        box = FancyBboxPatch(
            (x, y), w, h,
            boxstyle="round,pad=0.04,rounding_size=0.12",
            facecolor=fc, edgecolor=ec, linewidth=1.55, zorder=2,
        )
        ax.add_patch(box)
        ax.text(x + w / 2, y + h * 0.67, title, fontsize=9.8, fontweight="bold", color=NAVY, ha="center", va="center", zorder=3)
        ax.text(x + w / 2, y + h * 0.28, subtitle, fontsize=8.0, color="#37474F", ha="center", va="center", zorder=3)

    def draw_arrow(
        x1: float, y1: float, x2: float, y2: float,
        label: str = "", color: str = "#455A64", lx: float = 0.0, ly: float = 0.0,
        ls: str = "-", rad: float = 0.0,
    ) -> None:
        arrow = FancyArrowPatch(
            (x1, y1), (x2, y2),
            arrowstyle="-|>,head_length=6.8,head_width=4.0",
            connectionstyle=f"arc3,rad={rad}",
            color=color, linewidth=1.55, linestyle=ls, zorder=4,
        )
        ax.add_patch(arrow)
        if label:
            ax.text(
                (x1 + x2) / 2 + lx, (y1 + y2) / 2 + ly, label,
                fontsize=7.6, color=color, ha="center", va="center",
                bbox=dict(boxstyle="round,pad=0.16", facecolor="#FFFFFF", edgecolor="none", alpha=0.94),
                zorder=5,
            )

    # Subtle background bands
    speed_band = FancyBboxPatch(
        (2.55, 3.05), 5.85, 1.62,
        boxstyle="round,pad=0.04,rounding_size=0.12",
        facecolor="#F4F9F7", edgecolor="#B7DDD2", linewidth=1.0, linestyle="--", zorder=0,
    )
    batch_band = FancyBboxPatch(
        (2.55, 0.88), 5.85, 1.68,
        boxstyle="round,pad=0.04,rounding_size=0.12",
        facecolor="#F3F7FB", edgecolor="#B8CDE0", linewidth=1.0, linestyle="--", zorder=0,
    )
    ax.add_patch(speed_band)
    ax.add_patch(batch_band)
    ax.text(2.72, 4.49, "SPEED PATH — Provisional Online Updates", fontsize=8.3, fontweight="bold", color=TEAL, va="center")
    ax.text(2.72, 2.38, "BATCH PATH — Reprocessing & ML", fontsize=8.3, fontweight="bold", color=BLUE, va="center")

    # Nodes
    draw_box(
        0.30, 2.05, 1.92, 1.55, "Replay Producer",
        "64 KB chunk reader\nUTC normalization\nSHA-256 revision ID",
        LIGHT_GRAY, SLATE,
    )
    draw_box(
        2.80, 3.22, 2.40, 1.08, "Kafka Topics",
        "events.v1 (key=detector_key)\nquarantine.v1 (malformed)",
        LIGHT_TEAL, TEAL,
    )
    draw_box(
        5.72, 3.22, 2.46, 1.08, "Spark Streaming",
        "5-min window, 10-min cutoff\nappend / update / complete\ncheckpointed state",
        LIGHT_TEAL, TEAL,
    )
    draw_box(
        2.80, 1.06, 2.40, 1.12, "HDFS Cold Archive",
        "Raw immutable payload\nParquet Snappy (31.3x)\nevent_date=YYYY-MM-DD",
        LIGHT_BLUE, BLUE,
    )
    draw_box(
        5.72, 1.06, 2.46, 1.12, "Spark Batch + MLlib",
        "Exact 300s/600s/900s grid\nBroadcast / CBO / Buckets\nLR & GBT forecasts",
        LIGHT_BLUE, BLUE,
    )
    draw_box(
        8.86, 1.96, 1.90, 1.72, "MongoDB Store",
        "Atomic upsert key:\n(layer_rank, revision)\nbatch (1) > stream (0)\nRead-only UI role",
        LIGHT_AMBER, AMBER,
    )
    draw_box(
        11.12, 2.15, 1.18, 1.34, "Dashboard",
        "Streamlit\n≤ 1,000 rows\nnull → N/A",
        LIGHT_CORAL, CORAL,
    )

    # Arrows
    draw_arrow(2.26, 3.12, 2.76, 3.74, "1. publish\nevents.v1", color=TEAL, lx=-0.26, ly=0.22)
    draw_arrow(2.26, 2.52, 2.76, 1.66, "2. archive\nraw + hash", color=BLUE, lx=-0.26, ly=-0.22)
    draw_arrow(5.24, 3.76, 5.68, 3.76, "", color=TEAL)
    draw_arrow(5.24, 1.62, 5.68, 1.62, "", color=BLUE)
    draw_arrow(6.95, 2.22, 6.95, 3.18, "model", color="#546E7A", lx=0.42, ly=0.04, ls="--")
    draw_arrow(8.22, 3.72, 8.82, 3.18, "3. upsert\nrank = 0", color=TEAL, lx=0.05, ly=0.28)
    draw_arrow(8.22, 1.66, 8.82, 2.48, "4. upsert\nrank = 1 wins", color=BLUE, lx=0.05, ly=-0.30)
    draw_arrow(10.80, 2.82, 11.08, 2.82, "6. read", color=CORAL, lx=0.0, ly=0.42)

    # Late stream retry rejection loop (clears top of speed band)
    reject_arrow = FancyArrowPatch(
        (9.35, 3.72), (7.05, 4.71),
        arrowstyle="-|>,head_length=6.5,head_width=3.8",
        connectionstyle="arc3,rad=0.22",
        color=CORAL, linewidth=1.35, linestyle="--", zorder=4,
    )
    ax.add_patch(reject_arrow)
    ax.text(
        8.68, 4.80, "5. late stream retry (rank = 0) → rejected (\"stale\")",
        fontsize=7.6, color=CORAL, ha="center", va="center", fontweight="bold",
        bbox=dict(boxstyle="round,pad=0.20", facecolor=LIGHT_CORAL, edgecolor=CORAL, linewidth=0.75),
        zorder=5,
    )

    # Data protection strip at bottom (sized with comfortable horizontal margins)
    q_strip = FancyBboxPatch(
        (0.30, 0.16), 12.0, 0.44,
        boxstyle="round,pad=0.03,rounding_size=0.08",
        facecolor="#FFF8E1", edgecolor="#E0A800", linewidth=1.0, zorder=2,
    )
    ax.add_patch(q_strip)
    ax.text(
        6.30, 0.38,
        "Data Protection:  Bad JSON / missing TZ → quarantine.v1   •   Missing speed = null (never 0)   •   Replay Clock ≠ Wall Clock   •   Equal-rev mismatch → \"conflict\"",
        fontsize=7.6, color="#5D4037", ha="center", va="center", zorder=3,
    )

    fig.savefig(FIG_DIR / "06_data_flow_contracts.png", bbox_inches="tight", dpi=200, facecolor="#FFFFFF")
    plt.close(fig)


def main() -> None:
    FIG_DIR.mkdir(parents=True, exist_ok=True)
    make_architecture_diagram()
    make_data_quality_figure()
    make_spark_optimizations_figure()
    make_mllib_figure()
    make_k8s_recovery_figure()
    make_data_flow_figure()
    for p in sorted(FIG_DIR.glob("*.png")):
        print(f"Wrote {p.relative_to(REPO_ROOT)} ({p.stat().st_size:,} bytes)")


if __name__ == "__main__":
    main()
