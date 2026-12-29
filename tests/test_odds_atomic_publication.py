"""File and lock boundaries for one-commit odds publication."""

from __future__ import annotations

import fcntl
import json
import os
import subprocess
import socket
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

from scripts import export_odds_to_supabase_psql as exporter
from scripts import odds_delivery_quote_verification as quotes
from scripts.odds_atomic_publication import AtomicOddsPublication


class AtomicOddsPublicationTests(unittest.TestCase):
    def test_p3_conflict_deletes_stale_live_odds_inside_publication_transaction(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            report_path = Path(directory) / "report.json"
            scope_path = Path(directory) / "scope.json"
            report_path.write_text(json.dumps({"identity_isolation_conflicts": [{"fixture_id": 1}]}))
            scope_path.write_text(json.dumps({"observed_at": "2026-12-12T17:25:33Z"}))
            cursor = MagicMock()
            cursor.fetchone.return_value = (True,)
            cursor.fetchall.return_value = []
            cursor.rowcount = 2
            connection = MagicMock()
            connection.cursor.return_value.__enter__.return_value = cursor
            publication = object.__new__(AtomicOddsPublication)
            publication.connection = connection
            conflict = {"fixture_id": 1, "league_id": 591, "source_starting_at": "2026-12-20T15:30:00+00:00"}
            with patch.dict(os.environ, {"ODDS_SYNC_REPORT_PATH": str(report_path), "ODDS_P3_SOURCE_SCOPE_REPORT": str(scope_path)}), patch(
                "scripts.odds_atomic_publication.certify_p3_isolation", return_value=[conflict]
            ):
                report_path.write_text(json.dumps({"identity_isolation_conflicts": [conflict], "canonical_scope_sha256": "a" * 64, "generated_at": "2026-12-12T17:26:33Z"}))
                publication._prepare_p3_identity()
            statements = [call.args[0] for call in cursor.execute.call_args_list]
            self.assertTrue(any("delete from public.odds_outcomes" in statement and "using public.fixtures" in statement for statement in statements))
            self.assertEqual(publication.identity_report["deleted_conflict_odds_rows"], 2)

    def test_invalid_atomic_export_mode_fails_before_opening_any_source(self) -> None:
        with patch.dict(os.environ, {"ODDS_ATOMIC_PUBLISH_MODE": "invalid"}), patch.object(
            sys, "argv", ["export_odds_to_supabase_psql.py"]
        ):
            with self.assertRaisesRegex(SystemExit, "requires ODDS_ATOMIC_PUBLISH_MODE"):
                exporter.main()

    def test_rolled_back_p3_batch_is_private_to_the_guarded_publisher(self):
        wrapper = Path("scripts/vps/run_odds_p3.sh").read_text()
        setting = next(line for line in wrapper.splitlines()
                       if line.startswith("export ODDS_QUOTE_VERIFICATION_SPOOL_DIR="))
        with tempfile.TemporaryDirectory() as directory:
            common = Path(directory)
            private = Path(subprocess.check_output(
                ["bash", "-c", setting + '\necho "$ODDS_QUOTE_VERIFICATION_SPOOL_DIR"'],
                env={**os.environ, "ODDS_QUOTE_VERIFICATION_SPOOL_DIR": directory}, text=True,
            ).strip())
            (private / "pending").mkdir(parents=True)
            pending = private / "pending" / "p3-staged-verification.json.gz"
            pending.touch()
            quotes.restore_claimed(quotes.claim_pending(private))
            self.assertEqual(quotes.claim_pending(common), [])
            self.assertTrue(pending.exists())
            self.assertEqual(len(quotes.claim_pending(private)), 1)

    def test_pending_files_restore_after_rollback(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            spool = Path(directory)
            pending = spool / "pending"
            pending.mkdir()
            for name in ("p1.json", "p2.json.gz"):
                (pending / name).write_text("evidence", encoding="utf-8")
            claims = quotes.claim_pending(spool)
            self.assertEqual(len(claims), 2)
            self.assertFalse((pending / "p1.json").exists())
            self.assertFalse((pending / "p2.json.gz").exists())
            quotes.restore_claimed(claims)
            self.assertEqual(
                sorted(path.name for path in pending.glob("*.json*")),
                ["p1.json", "p2.json.gz"],
            )

    def test_files_archive_only_on_explicit_finalization(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            spool = Path(directory)
            pending = spool / "pending"
            pending.mkdir()
            (pending / "p2.json").write_text("evidence", encoding="utf-8")
            claims = quotes.claim_pending(spool)
            self.assertFalse((spool / "processed" / "p2.json").exists())
            quotes.archive_claimed(claims, spool)
            self.assertTrue((spool / "processed" / "p2.json").exists())
            self.assertFalse((pending / "p2.json").exists())

    def test_dead_local_claim_is_recovered_without_waiting_thirty_minutes(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            spool = Path(directory)
            pending = spool / "pending"
            pending.mkdir()
            dead = pending / f".p2.json.processing-{socket.gethostname()}-999999999"
            dead.write_text("evidence", encoding="utf-8")
            claims = quotes.claim_pending(spool)
            self.assertEqual([original.name for original, _claimed in claims], ["p2.json"])
            quotes.restore_claimed(claims)
            self.assertTrue((pending / "p2.json").exists())

    def test_monotonic_match_without_exact_ledger_is_rejected(self) -> None:
        document = {"run_id": "observed-run-1001", "quotes": [{"fixture_id": 1001}]}
        prepared = [(document, document["quotes"], [])]
        with patch.object(quotes, "record_document", return_value={
            "supplied": 1, "matched": 1, "written": 0,
        }), patch.object(
            quotes, "assert_current_verified",
            side_effect=RuntimeError("old ledger identity"),
        ) as exact:
            with self.assertRaisesRegex(RuntimeError, "old ledger identity"):
                quotes.record_claimed(object(), prepared)
            exact.assert_called_once()

    def test_postcommit_archive_error_returns_unarchived_file_to_pending(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            spool = Path(directory)
            pending = spool / "pending"
            pending.mkdir()
            (pending / "p2.json").write_text("evidence", encoding="utf-8")
            publication = object.__new__(AtomicOddsPublication)
            publication.mode = "delivery"
            publication.spool_dir = spool
            publication.claims = quotes.claim_pending(spool)
            publication.committed = True
            publication.release_report = None
            with patch(
                "scripts.odds_atomic_publication.archive_claimed",
                side_effect=OSError("archive unavailable"),
            ):
                with self.assertRaisesRegex(OSError, "archive unavailable"):
                    publication.finalize()
            self.assertTrue((pending / "p2.json").exists())

    def test_p3_writer_fd_is_released_while_parent_still_open(self) -> None:
        with tempfile.NamedTemporaryFile() as lock:
            fcntl.flock(lock.fileno(), fcntl.LOCK_EX)

            def pass_writer_fd() -> None:
                os.dup2(lock.fileno(), 9)

            child = subprocess.run(
                [sys.executable, "-c",
                 "from scripts.odds_atomic_publication import AtomicOddsPublication;"
                 "AtomicOddsPublication.release_p3_writer_lock()"],
                cwd=Path(__file__).resolve().parents[1],
                env={**os.environ, "ODDS_SYNC_LOCK_FILE": lock.name},
                preexec_fn=pass_writer_fd,
                close_fds=False,
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(child.returncode, 0, child.stderr)
            with open(lock.name, "r+") as other:
                fcntl.flock(other.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                fcntl.flock(other.fileno(), fcntl.LOCK_UN)


if __name__ == "__main__":
    unittest.main()
