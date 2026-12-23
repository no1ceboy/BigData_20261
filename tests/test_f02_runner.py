"""Failure boundaries of the F02 host runner; no Docker/dependencies required."""
import importlib.util
import json
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("f02_runner", ROOT / "scripts/f02.py")
runner = importlib.util.module_from_spec(spec)
spec.loader.exec_module(runner)


class F02RunnerTests(unittest.TestCase):
    def test_profile_injection_rejected_before_any_service_action(self):
        cfg = json.loads((ROOT / "deployment/f02/dev.json").read_text())
        cfg["limits"]["worker"] = "3g; arbitrary-command"
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "config.json"
            path.write_text(json.dumps(cfg))
            with patch.object(runner.subprocess, "run") as command:
                self.assertEqual(runner.main(["--config", str(path), "--check-config"]), 2)
                command.assert_not_called()

    def test_check_config_does_not_require_docker(self):
        with patch.object(runner.subprocess, "run") as command:
            self.assertEqual(runner.main(["--check-config"]), 0)
            command.assert_not_called()

    def test_evidence_cannot_be_overwritten(self):
        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp) / "manifest.json"
            p.write_text("original evidence")
            with patch.object(runner.subprocess, "run") as command:
                self.assertEqual(runner.main(["--report-dir", tmp]), 2)
                self.assertEqual(p.read_text(), "original evidence")
                command.assert_not_called()

    def test_missing_engine_preserves_failure_without_starting_services(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "new"
            with patch.object(runner.subprocess, "check_output", return_value="test-git-sha"), \
                 patch.object(runner.subprocess, "run", return_value=subprocess.CompletedProcess([], 1)) as cmd:
                self.assertEqual(runner.main(["--report-dir", str(out)]), 1)
            self.assertEqual(json.loads((out / "manifest.json").read_text())["status"], "failed")
            self.assertFalse(json.loads((out / "results.json").read_text())["checks"][0]["passed"])
            self.assertEqual(cmd.call_count, 1)
            self.assertEqual(cmd.call_args.args[0], ["docker", "info"])

    def test_existing_project_never_touched_or_cleaned(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "new"
            with patch.object(runner.subprocess, "check_output", return_value="existing-container"), \
                 patch.object(runner.subprocess, "run", return_value=subprocess.CompletedProcess([], 0)) as cmd:
                self.assertEqual(runner.main(["--report-dir", str(out)]), 1)
            self.assertEqual(cmd.call_count, 1)
            self.assertIn("already has containers", json.loads((out / "manifest.json").read_text())["error"])


if __name__ == "__main__":
    unittest.main()
