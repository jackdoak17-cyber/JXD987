from __future__ import annotations

import os
import subprocess
import tempfile
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
WRAPPER = ROOT / "scripts/vps/run_odds_p3.sh"


class P3WrapperVerifyOnlyTests(unittest.TestCase):
    def test_helper_smoke_exits_before_pipeline_mutations(self) -> None:
        with tempfile.TemporaryDirectory() as folder:
            temp = Path(folder)
            bin_dir = temp / "bin"
            bin_dir.mkdir()
            (bin_dir / "flock").write_text("#!/bin/sh\nexit 0\n")
            (bin_dir / "timeout").write_text("#!/bin/sh\nshift 3\nexec \"$@\"\n")
            for path in bin_dir.iterdir():
                path.chmod(0o755)

            report = temp / "existing-report.json"
            report.write_text("preserve this report")
            env = {
                **os.environ,
                "PATH": f"{bin_dir}:{os.environ['PATH']}",
                "ODDS_P3_VERIFY_ONLY": "true",
                "PIPELINE_EVIDENCE_FILE": str(report),
                "TMPDIR": str(temp),
            }
            run = subprocess.run(["bash", str(WRAPPER)], cwd=ROOT, env=env, capture_output=True, text=True)
            self.assertEqual(run.returncode, 0, run.stderr)
            self.assertIn("P3 helper contract verified", run.stdout)
            self.assertEqual(report.read_text(), "preserve this report")
            self.assertEqual(sorted(path.name for path in temp.iterdir()), ["bin", "existing-report.json"])

    def test_wrapper_syntax(self) -> None:
        run = subprocess.run(["bash", "-n", str(WRAPPER)], capture_output=True, text=True)
        self.assertEqual(run.returncode, 0, run.stderr)


if __name__ == "__main__":
    unittest.main()
