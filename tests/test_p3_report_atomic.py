from __future__ import annotations

import json
import os
import stat
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from scripts.p3_report_handoff import write_report_atomic


class P3ReportAtomicTests(unittest.TestCase):
    def setUp(self) -> None:
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.report = Path(temporary.name) / "p3-report.json"
        self.old = {"generated_at": "2026-12-11T00:40:00Z", "moneyline_coverage": [{"fixture_id": 1}]}
        self.new = {"generated_at": "2026-12-11T01:26:19Z", "moneyline_coverage": [{"fixture_id": 2}]}
        self.report.write_text(json.dumps(self.old), encoding="utf-8")
        self.report.chmod(0o644)

    def test_reader_sees_complete_old_or_new_report_during_replace(self) -> None:
        real_replace = os.replace

        def inspect_before_replace(source: Path, destination: Path) -> None:
            self.assertEqual(json.loads(self.report.read_text(encoding="utf-8")), self.old)
            self.assertEqual(json.loads(source.read_text(encoding="utf-8")), self.new)
            real_replace(source, destination)

        with patch("scripts.p3_report_handoff.os.replace", side_effect=inspect_before_replace):
            write_report_atomic(self.report, self.new)

        self.assertEqual(json.loads(self.report.read_text(encoding="utf-8")), self.new)
        self.assertEqual(list(self.report.parent.glob(".p3-report.json.*.tmp")), [])
        self.assertEqual(stat.S_IMODE(self.report.stat().st_mode), 0o644)

    def test_failed_replace_preserves_previous_report_and_cleans_temp(self) -> None:
        with patch("scripts.p3_report_handoff.os.replace", side_effect=OSError("simulated rename failure")):
            with self.assertRaisesRegex(OSError, "simulated rename failure"):
                write_report_atomic(self.report, self.new)

        self.assertEqual(json.loads(self.report.read_text(encoding="utf-8")), self.old)
        self.assertEqual(list(self.report.parent.glob(".p3-report.json.*.tmp")), [])

    def test_partial_write_does_not_replace_complete_report(self) -> None:
        with patch("scripts.p3_report_handoff.os.fsync", side_effect=OSError("simulated write failure")):
            with self.assertRaisesRegex(OSError, "simulated write failure"):
                write_report_atomic(self.report, self.new)

        self.assertEqual(json.loads(self.report.read_text(encoding="utf-8")), self.old)
        self.assertEqual(list(self.report.parent.glob(".p3-report.json.*.tmp")), [])

    def test_failed_fetch_archives_report_and_removes_canonical_path(self) -> None:
        script = Path(__file__).resolve().parents[1] / "scripts" / "p3_report_handoff.py"
        subprocess.run(
            [sys.executable, str(script), "--archive-failed", str(self.report)],
            check=True,
            capture_output=True,
            text=True,
        )

        self.assertFalse(self.report.exists())
        archived = list(self.report.parent.glob("p3-report.json.failed-*"))
        self.assertEqual(len(archived), 1)
        self.assertEqual(json.loads(archived[0].read_text(encoding="utf-8")), self.old)


if __name__ == "__main__":
    unittest.main()
