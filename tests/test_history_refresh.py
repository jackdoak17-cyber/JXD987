from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import MagicMock, patch

from scripts import history_refresh as history


class RotationTests(unittest.TestCase):
    now = datetime(2026, 12, 29, tzinfo=timezone.utc)

    def test_cadence(self):
        for days in [14,90]:
            self.assertEqual(history.decision(self.now,None,"x",None,None,days),
                             ("same","agrees",self.now+timedelta(days=days)))

    def test_confirmed_change_is_not_a_publication(self):
        for hours, key, state in [(23,"x","checking"),(24,"x","confirmed"),(25,"y","checking")]:
            prior = ("x",self.now-timedelta(hours=hours))
            self.assertEqual(history.decision(self.now,prior,key,"crosses",None,14)[0],state)

    def test_contradiction_wins_over_matching_replies(self):
        for reason in ["keeper minutes","lost facts","protected repair","fixture identity or score"]:
            prior = ("x",self.now-timedelta(days=3))
            state,why,due = history.decision(self.now,prior,"x","changed",reason,90)
            self.assertEqual((state,why,due),("held",reason,self.now+timedelta(days=90)))

    def test_outage_does_not_mark_missing_or_pause_any_season(self):
        db = MagicMock()
        cur = db.cursor.return_value.__enter__.return_value
        cur.fetchone.return_value = (False,)
        with patch.object(history,"choose",return_value=([(1,8,2,14)],9,[2,3,4])), patch.object(history,"observe") as record:
            self.assertIn("paused",history.run(db,[8],lambda ids:{}))
            record.assert_not_called()
            self.assertEqual(cur.execute.call_count,3)

    def test_empty_multi_season_batch_only_advances_with_working_control(self):
        db = MagicMock()
        cur = db.cursor.return_value.__enter__.return_value
        cur.fetchone.side_effect = [(False,), (101,)]
        fetch = MagicMock(side_effect=[{}, {101:{"id":101}}])
        rows = [(1,8,2,14),(2,9,3,90)]
        with patch.object(history,"choose",return_value=(rows,None,[])), patch.object(history,"observe",return_value="missing") as record:
            self.assertEqual(history.run(db,[8,9],fetch),{"missing":2})
            self.assertEqual(fetch.call_count,2)
            self.assertEqual(record.call_count,2)

    def test_late_work_keeps_priority(self):
        db = MagicMock()
        fetch = MagicMock()
        db.cursor.return_value.__enter__.return_value.fetchone.return_value = (True,)
        self.assertIn("paused",history.run(db,[8],fetch))
        fetch.assert_not_called()

    def test_single_bulk_probe_budget(self):
        cur = MagicMock()
        cur.fetchall.return_value = [(i,i,1,14) for i in range(5)]
        cur.fetchone.return_value = (99,[10,11,12,13,14])
        rows,season,ids = history.choose(cur,[8])
        self.assertEqual((len(rows),season,ids),(2,99,[10,12,14]))

    def test_stale_import_does_not_advance_receipt(self):
        db = MagicMock()
        db.cursor.return_value.__enter__.return_value.rowcount = 0
        self.assertEqual(history.save(db,1,2,"old","key","same","agrees",self.now,{}),"stale")

    def test_quiet_queue_and_timeout_preserve_report(self):
        from scripts import reconcile_stats_provider_queue as queue
        with tempfile.TemporaryDirectory() as temp:
            report = Path(temp)/"r.json"
            def timeout(*args, **kwargs):
                self.assertEqual(json.loads(report.read_text())["status"],"success")
                raise subprocess.TimeoutExpired("history",30)
            db = MagicMock()
            db.closed = False
            with patch.dict(os.environ,STATS_HISTORY_ROTATION="1",JXD_DB_PATH=temp+"/temp.db",
                            SUPABASE_DB_URL_SESSION="postgres://unused"), \
                 patch.object(queue,"source_connection",return_value=sqlite3.connect(":memory:")), \
                 patch.object(queue,"SportMonksClient"), patch.object(queue,"acquire_process_lock",return_value=0), \
                 patch.object(queue,"candidate_target_fixture_ids",return_value=[]), \
                 patch.object(queue.psycopg2,"connect",return_value=db), \
                 patch.object(queue,"due_rechecks",return_value=[]) as reviewed, \
                 patch.object(queue,"accepted_revision_receipts",return_value=[]), \
                 patch.object(queue.subprocess,"run",side_effect=timeout) as child, \
                 patch.object(sys,"argv",["queue","--leagues","8","--batch-size","20","--report-json",str(report)]):
                self.assertEqual(queue.main(),0)
                reviewed.assert_called_once()
                child.assert_called_once()
