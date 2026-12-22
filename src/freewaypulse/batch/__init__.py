"""FreewayPulse historical Spark batch processing and reconciliation module (Task S02)."""

from freewaypulse.batch.aggregates import (
    DAILY_QUALITY_CATEGORIES,
    classify_speed_native_spark,
    classify_speed_udf_spark,
    compute_completeness_weighted_custom_spark,
    compute_completeness_weighted_native_spark,
    compute_correction_discrepancy_spark,
    compute_exact_grid_lags_and_windows_spark,
    compute_traffic_and_quality_windows_spark,
    generate_tombstones_spark,
    pivot_and_unpivot_daily_quality_spark,
)
from freewaypulse.batch.benchmarks import (
    capture_physical_plan,
    run_bucketing_probe,
    run_caching_benchmark,
    run_join_strategy_benchmark,
    run_partition_pruning_benchmark,
)
from freewaypulse.batch.weather_join import (
    MAX_WEATHER_AGE_SECONDS,
    join_weather_as_of_spark,
    normalize_weather_units_spark,
)

__all__ = [
    "DAILY_QUALITY_CATEGORIES",
    "MAX_WEATHER_AGE_SECONDS",
    "classify_speed_native_spark",
    "classify_speed_udf_spark",
    "compute_traffic_and_quality_windows_spark",
    "generate_tombstones_spark",
    "compute_correction_discrepancy_spark",
    "compute_exact_grid_lags_and_windows_spark",
    "pivot_and_unpivot_daily_quality_spark",
    "compute_completeness_weighted_native_spark",
    "compute_completeness_weighted_custom_spark",
    "normalize_weather_units_spark",
    "join_weather_as_of_spark",
    "capture_physical_plan",
    "run_join_strategy_benchmark",
    "run_partition_pruning_benchmark",
    "run_caching_benchmark",
    "run_bucketing_probe",
]
