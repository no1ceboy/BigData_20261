# Phase 01 evidence index

Snapshot: 2 December 2026, local repository main `a5db12c`; fetched integration branch `016b00c`. Results describe this environment and inspected source, not a new production deployment. CI belongs to integration implementation commit `3a3beab`; see GitHub snapshot for the PR and run. Later branch documentation commit has no equivalent new CI assertion.

- `test-config.txt`, `test-platform.txt`, `test-traffic-state.txt`: local Python standard-library tests (5, 8 and 5 tests respectively). These do not run Spark or Kafka.
- `producer-config-probe.txt`: temporary three-station input and stub Kafka client exercised main producer's configuration/selection. `branch-producer-config-probe.txt`: corresponding in-memory integration-branch source probe. These are offline behavior probes, not broker tests; no debug scripts or fixture files are retained.
- `compose-config.txt`: Compose configuration validation only, without launching services.
- `environment.txt`, `hardware.json`, `java.txt`: point-in-time host and capacity information; free space and memory change over time.
- `github-status.json`: compact read-only PR, branch and CI snapshot; CI details in repository audit.

The three standard-library suites can be repeated from the repository root in PowerShell, without writing bytecode:

```powershell
$env:PYTHONPATH = 'src'
$env:PYTHONDONTWRITEBYTECODE = '1'
python -m unittest discover -s tests -p test_config.py -v
python -m unittest discover -s tests -p test_platform.py -v
python -m unittest discover -s tests -p test_traffic_state.py -v
```

Docker engine was stopped and host Spark/Kafka test dependencies were absent. Limited disk and available memory made a full local container run inappropriate; the successful remote CI result and these local tests have different scopes. Preserve the existing untracked PORTAL and investigation files; do not stage the entire working tree indiscriminately.
