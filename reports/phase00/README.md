# Phase 00 reproduction and evidence guide

> Publication scope: this repository includes the investigation narrative and scripts. Downloaded/source-derived artifacts and figures remain local pending redistribution review; cited local paths are not expected in a fresh clone. Reproduction requires separately obtained input data.

Run from the repository root with Python 3.11, pandas, numpy, matplotlib and an America/Los_Angeles timezone database (install tzdata on Windows if needed). Exact versions appear in results/environment.json. Raw month and metadata must be present in data/portal-i205n-2026-11; download-status.json records original daily requests. These scripts rewrite Phase 00 results and figures, never raw data:

```
python scripts/phase00/analyze.py
python scripts/phase00/explore.py
python scripts/phase00/coverage.py
```

## Figure guide

1. `01-station-map.png`: projected source coordinates; color is milepost. CRS is unverified.
2. `02-candidate-network.png`: stations connected in milepost order only; ramp connections and direction are not validated.
3. `03-detector-coverage.png`: rows per detector/day; lower counts and long gaps are visible; active metadata is not proof of operation.
4. `04-completeness.png`: countreadings distribution and nominal detector coverage.
5. `05-quality-ranking.png`: most rows failing provisional range checks by detector.
6. `06-distributions.png`: speed, volume and occupancy; plot truncates out-of-range values, which are counted in summary.json.
7. `07-hourly-speed.png`: pooled speed by local hour shows an afternoon decrease; does not control detector composition.
8. `08-weekday-weekend.png`: pooled weekday and weekend comparison, not causal.
9. `09-space-time.png`: Nov 24 available-lane means at stations; white indicates absent filtered data; rows are ordered, not equally spaced geographically. Ramp inclusion and unverified topology preclude causal or propagation claims.
10. `10-detector-102300.png`: a day with invalid occupancy and small sample counts at the Foster-labelled detector.
11. `11-nov1-coverage.png`: counts by timestamp on daylight-saving day; 24 global intervals are absent, cause unknown.
12. `12-persistence.png`: held-out speed-prediction MAE overall and by current-speed group; detector-level valid complete pairs only.

## Additional API requests during Phase 00

All requests were read-only HTTPS GETs to `https://new.portal.its.pdx.edu/highways/api/freewaydata/`. Twelve equal-date, five-minute queries on Nov 24 for highway IDs 1–12 and their outcomes/URLs are recorded in `results/api-probes.json`. Calls were sequential with at least 0.5 seconds between them; the service's formal rate limit was not found. A 5-minute I-205 north query on 2017-05-01 with equal start/end dates returned HTTP 200 and 55 rows at one instant. A 20-second equal-date query on Nov 24 returned HTTP 200 with an empty array. An undocumented timestamp-range query for Nov 24 00:00–00:05 at 20-second resolution also returned HTTP 200 with an empty array; this does not establish the format is supported for those parameters or that data do not exist. A five-minute query spanning Oct 31–Nov 3 confirmed no returned rows in either missing Nov 1 hour; this does not identify the reason. These exploratory responses were not retained as source datasets; no large acquisition was performed.
