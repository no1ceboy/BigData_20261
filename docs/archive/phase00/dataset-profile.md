# PORTAL dataset profile — Phase 00

> Historical record. Use the [documentation guide](../../README.md) for current specifications; later dated updates may supersede earlier findings.

The local input comprises 30 daily JSON gzip files for I-205 north, Nov 1–30 2026 (Pacific time); 569,940 rows, 72 detectors and 23 metadata-matched stations. All 72 detectors match metadata; 23 station IDs join. Source downloaded data plus metadata are in `data/portal-i205n-2026-11/`; SHA-256 hashes are in `reports/phase00/results/summary.json`.

Five-minute expected timestamps use timezone-aware instants: 8,652 slots including the 25-hour daylight-saving day. 8,628 slots appear for at least one detector; 24 do not, corresponding to Nov 1 01:00–01:55 PDT and 23:00–23:55 PST. A wider Oct 31–Nov 3 API query also returned neither period. This identifies a response/data gap, not its cause. All detector metadata bounds span the month, giving 622,944 nominal detector/slot combinations, of which 53,004 are absent. Active metadata is not proof of continuous operational availability or request completeness. Longest absent sequences include detectors 101048 and 101049, 8,425 minutes from Nov 24 18:45 UTC through Nov 30 15:05 UTC inclusive; these may reflect outages or selection/source issues. See `active-coverage-by-detector.csv` and `missing-runs.csv`.

There are 968 rows with occupancy outside [0,100], 34 negative volumes, and 16 speeds outside [0,120] mph. Their union is 984 rows, showing overlap. 129,047 rows have countreadings <15 and 5,370 have missing speed; each missing-speed row has zero volume. Zero speed with positive volume appears 237 times, a suspicion rather than confirmed failure. There are no repeated detector/UTC-time/resolution keys. Detector 102300 has 813 out-of-range occupancy rows of 5,149 returned; it belongs to station 1047, labeled Foster to NB I-205. Do not assert its lane is mainline without further evidence.

Frozen-value probe found no runs of 12 successive identical speed, volume and occupancy values; this strict rule can miss frozen individual fields. A >30 mph five-minute speed-change heuristic flagged 1,204 adjacent pairs; legitimate rapid changes and quality issues are both possible. Raw data are never replaced. Full reproducible counts and overlap tables are in `summary.json` and `exploratory-results.json`.

---

## Phase 00B update — 1 December 2026

See [Phase 00B decision](phase00-decision.md). The 23 station IDs in this profile match station metadata but must not be treated as 23 verified mainline physical locations: the PORTAL map can use the same numeric ID for a freeway and a ramp. The Phase 00 candidate edge chain is not a verified current network.
