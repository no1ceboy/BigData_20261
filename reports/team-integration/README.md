# Team integration — 8 December 2026

The integration branch combines the approved foundation `98ce1a0`, Thanh's `5b94a71` (F02/P01), Long's `b77c313` (I01/I03), Son's `587d68d` (D01/D02/D03/F03/R01), and the lead's previously uncommitted A01 reference. The original branches and local A01 worktree are preserved. Merges had no Git conflicts; that alone does not establish behavioral integration.

## Checks on this combined tree

On Windows/Python 3.11 with `PYTHONPATH=src;tests`, the `unittest` modules `test_config test_platform test_traffic_state test_phase03_documents test_phase03_fixtures test_phase03_timing test_f01_contract test_specification_v2 test_d01_metadata_weather test_d02_quality test_d03_acquire test_f02_runner test_storage_identity` passed **73 tests**. Separately `test_portal_conditions test_traffic_state` passed **10 tests**. With a temporary pytest installation, `pytest -q -p no:cacheprovider tests/test_portal_producer.py tests/test_dashboard.py` passed **10 tests** with one third-party pytest plugin deprecation warning. No services were launched for these checks. Independent source hash implementations in D01 and I01 produced matching canonical bytes on all six F01 identity vectors.

These are component checks and a narrow cross-component contract check. They do not demonstrate a PORTAL raw-to-dashboard pipeline or prove producer, metadata, Spark and storage integration. P01 previously passed real HDFS/Mongo tests on its source commit; see [P01 evidence](../P01/README.md), not a new integrated runtime result.

## Current work and blockers

- F02 local components passed on Thanh's environment; F03 host evidence and team review are outstanding. P01 has real container and CI acceptance evidence but requires downstream review/integration.
- Son supplies metadata/weather/quality code and a resumable, approval-gated acquisition engine. D01 acceptance remains pending clean and reproducible evidence review, eligibility decisions and lead decision on weather coverage denominator and fallback. Weather v2 pilot reports recommend traffic-only fallback pending lead approval; they do not authorize final acquisition.
- F03 is preliminary. One recorded snapshot showed low free memory and only 9.36 GiB free on C:, while D: had more room. Values and network/access need reproducible rechecking; no storage relocation is authorized by this merge.
- Long's producer/dashboard component tests pass offline; no new broker/dashboard integration run was done. Tuan's S01 PORTAL Spark validation and the end-to-end I02 slice remain necessary.
- A01 remains a small local reference with synthetic tests, not a Spark implementation. A02/A03 model training and final evaluation remain future work.
- D03 bulk acquisition requires approved scope, source conditions and storage budget. No bulk download, service launch or paid resource provision was performed during this integration.

PR #5 remains open; PR #4's commits already appear in the foundation. Do not merge both independently without reviewing duplicate changes and branch relationships. Review this integration branch before merging to `main`.
