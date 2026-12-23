# A01 reference implementation check

The Python reference implements quality-validated detector labels, equal-detector station means and coverage, low-speed episodes and local-time recurrence. It requires resolved, deduplicated silver inputs; invalid values and ambiguous duplicates raise errors instead of being silently included. It is an executable reference for Spark implementation, not a distributed job or a serving product.

Run from the repository root in PowerShell:

```powershell
$env:PYTHONPATH='src;tests'
$env:PYTHONDONTWRITEBYTECODE='1'
python -m unittest -v test_portal_conditions test_traffic_state test_phase03_documents
```

Observed: 12 tests passed on Python 3.11. Synthetic cases cover threshold boundaries, 20/60 mph station mean and 50% coverage, missing and unknown data, namespace collisions, duplicate detection, missing-run breaks, five-day recurrence and daylight-saving offsets. No real traffic or service was used.

Integration is pending: D01 effective-dated membership and S01 validated silver inputs, Spark batch/stream implementations and parity tests, actual output schemas/paths and E02 quality-gating comparison. Therefore this result does not satisfy final A01 acceptance. A recurrence eligible day here means an observed usable interval; explicit active-but-missing grid handling must be supplied by the upstream pipeline. Python `zoneinfo` needs the America/Los_Angeles timezone database in the target runtime.
