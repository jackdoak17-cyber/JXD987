from __future__ import annotations

import subprocess
import unittest
from pathlib import Path


COMMON = Path(__file__).resolve().parents[1] / "scripts/vps/common.sh"


class HealthcheckPingTests(unittest.TestCase):
    def run_ping(self, body: str) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            ["bash", "-c", 'source "$1"\n' + body, "bash", str(COMMON)],
            capture_output=True,
            text=True,
            check=False,
        )

    def test_transport_error_logs_neither_url_nor_curl_output(self) -> None:
        run = self.run_ping('''
curl() { printf '%s\n' "$*"; printf '%s\n' "$*" >&2; return 6; }
healthcheck_ping https://example.invalid/private-test-ping
''')
        self.assertEqual(run.returncode, 1)
        self.assertEqual(run.stdout, "")
        self.assertIn("Healthcheck heartbeat delivery failed", run.stderr)
        self.assertNotIn("private-test-ping", run.stderr)

    def test_success_and_disabled_pings_preserve_delivery_behaviour(self) -> None:
        run = self.run_ping('''
attempts=0
curl() {
  [[ "$*" == '-fsS --max-time 10 --retry 2 https://example.invalid/private-test-ping' ]] || return 1
  attempts=$((attempts + 1))
}
healthcheck_ping ''
healthcheck_ping https://example.invalid/private-test-ping
[[ "$attempts" == 1 ]]
''')
        self.assertEqual(run.returncode, 0, run.stderr)
        self.assertEqual(run.stderr, "")
