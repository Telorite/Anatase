"""Unit-тесты для scripts/require_ci_checks.py (без сети)."""
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

SCRIPT = Path(__file__).resolve().parents[1] / "scripts/require_ci_checks.py"
SHA = "90c78c5f706e8383b54396becfd3477674f65f69"
REQUIRED = ["unit", "postgres", "features"]


def run_gate(check_runs):
    with tempfile.NamedTemporaryFile(
        "w", suffix=".json", delete=False, encoding="utf-8"
    ) as handle:
        json.dump({"check_runs": check_runs}, handle)
        path = handle.name
    try:
        return subprocess.run(
            [sys.executable, str(SCRIPT), "--check-runs-file", path, SHA, *REQUIRED],
            capture_output=True,
            text=True,
            timeout=30,
        )
    finally:
        Path(path).unlink(missing_ok=True)


def ok(run_id, name):
    return {"id": run_id, "name": name, "status": "completed", "conclusion": "success"}


class RequireCiChecks(unittest.TestCase):
    def test_all_required_success_passes(self):
        result = run_gate([ok(1, "unit"), ok(2, "postgres"), ok(3, "features")])
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("all required CI checks passed", result.stdout)

    def test_missing_check_fails_closed(self):
        result = run_gate([ok(1, "unit"), ok(2, "postgres")])
        self.assertEqual(result.returncode, 1)
        self.assertIn("features: no check run", result.stderr)

    def test_latest_failure_overrides_earlier_success(self):
        result = run_gate([
            ok(1, "unit"), ok(5, "unit") | {"conclusion": "failure"},
            ok(2, "postgres"), ok(3, "features"),
        ])
        self.assertEqual(result.returncode, 1)
        self.assertIn("unit:", result.stderr)

    def test_latest_success_after_failure_passes(self):
        result = run_gate([
            {"id": 1, "name": "unit", "status": "completed", "conclusion": "failure"},
            ok(9, "unit"), ok(2, "postgres"), ok(3, "features"),
        ])
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_in_progress_fails(self):
        result = run_gate([
            {"id": 1, "name": "unit", "status": "in_progress", "conclusion": None},
            ok(2, "postgres"), ok(3, "features"),
        ])
        self.assertEqual(result.returncode, 1)

    def test_unrelated_checks_ignored(self):
        result = run_gate([
            ok(1, "unit"), ok(2, "postgres"), ok(3, "features"),
            {"id": 4, "name": "rust", "status": "completed", "conclusion": "failure"},
        ])
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)


if __name__ == "__main__":
    unittest.main(verbosity=2)
