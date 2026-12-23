# Phase 00B: reproduction and bounded request log

> Publication scope: this repository includes the investigation narrative and scripts. Downloaded/source-derived artifacts and figures remain local pending redistribution review; cited local paths are not expected in a fresh clone. Reproduction requires separately obtained input data.

## Reproduction

Run from the repository root with Python 3.11 (standard library only):

```powershell
python scripts/phase00b/metadata.py
python scripts/phase00b/probe_history.py
```

`metadata.py` reads the existing local month metadata and the small source evidence files in `reports/phase00/results/`. It writes the candidate inventories, historical edge table and metadata findings under `reports/phase00b/results/`. Candidates are not verified physical lane classifications. `probe_history.py` issues 12 sequential live requests separated by at least one second and rewrites its own historical-probe report. A server error or empty result must not be interpreted as proof data are unavailable. Results may change.

## Requests made on 1 December 2026

- `GET https://new.portal.its.pdx.edu/stations/` and its `/static/CACHE/js/output.218dc6cafce3.js`: inspect frontend station grouping and request endpoint. That asset name may change.
- `GET https://new.portal.its.pdx.edu/stations/stationlist/2026-11-01/2026-11-30` and `/stations/stationlist/`: both 200; the dated response was 415,255 bytes and is saved as `reports/phase00/results/phase00b-stationlist.json`. The response itself declares EPSG:4326 and uses `reference_id` namespaced keys.
- `GET https://new.portal.its.pdx.edu/static/files/fhwa/FreewayData.zip` with bounded HTTP Range requests: a 65,536-byte ZIP tail plus short local headers and compressed ranges for the three small metadata members only. This did not download the 102 MB archive or its detector observations. Extracts saved with `phase00b-historical-` names in `reports/phase00/results/`.
- Twelve sequential five-minute data requests: equal start and end dates 2024-05-15, 2025-05-15, 2026-05-15; highway IDs 1, 3, 7, 11; `format=json`. HTTP status, URL, UTC request time, bytes, duration, detector IDs and response SHA-256 are in `results/historical-probes.json`. Each response was capped at 1 MiB; one-second pacing was applied. No complete response files were retained.
- Two GETs of the NWS KPDX observation endpoint with November 24 08:00 UTC to November 25 08:00 UTC; first page limited to 10 then 100 records. The second returned a pagination cursor. A reduced set of 100 weather records and URL was saved in `results/weather-probe.json`; a backward-looking match against local traffic was exploratory only and returned 15,153 matches among 18,401 rows under a two-hour age bound. This is not a complete daily join.
- Public PORTAL, historical FHWA, NWS and NOAA documentation pages were inspected. No incident, full traffic, or full weather dataset was acquired. No contractual terms or numeric API quota were found; absence is not permission.

Stationlist and historical metadata are source evidence, not raw traffic. `metadata-findings.json` documents the coordinate comparison and historical edge scope. The Phase 00 `candidate-edges.csv` is not a verified current network.

## Mainline follow-up — 1 December 2026

`python scripts/phase00b/select_candidates.py` reads existing source evidence and the Phase 00 detector profile to reproduce the 32-detector, 11-station lower-ambiguity candidate list and summary. Four GET requests to `/stations/twoquantities/` on 1 December, with short Nov 24 ranges and `freeway_1047`, `ramp_1047`, or `freeway_3103`, returned HTTP 400 `Invalid request`; these did not establish detector membership. The official station page and its JavaScript were inspected to understand namespaced reference IDs. See `docs/archive/phase00/phase00b-mainline-investigation.md`.

## Freeway lane verification — 2 December 2026

`verify_freeway_lanes.py` records each of 72 requests to PORTAL `/stations/twoquantities/` for one day and one freeway station/lane, and compares speed and occupancy with stored traffic records at matching UTC timestamps. At most two requests ran concurrently with a 0.5-second per-worker delay. `freeway-lane-comparison.json` records URLs, dates, HTTP status, response hashes, comparison counts and mismatches. `summarize_freeway_matches.py` combines that evidence with detector, station and map mileposts in `i205n-freeway-view-matches.csv`. These are read-only exploratory requests; no traffic or pipeline was modified.
