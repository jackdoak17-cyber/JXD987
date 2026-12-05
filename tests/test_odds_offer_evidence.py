from __future__ import annotations

import tempfile
import json
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

from scripts.odds_quote_verification import load_document, validate_document, write_observation_document
from scripts.sync_odds import (
    OFFER_EVIDENCE_MAX_BYTES,
    cap_offer_evidence,
    finish_offer_evidence,
    offer_book_evidence,
    parse_player_market_rows,
)


class OfferEvidenceTests(unittest.TestCase):
    def book(self, markets, rows=(), *, bookmaker=4, owned=True):
        return offer_book_evidence(
            fixture_id=19778797, event_id=76638874, bookmaker_id=bookmaker,
            bookmaker_present=True, selected_for_fixture=True,
            write_owned=owned, staged=False, markets=markets, rows=list(rows),
            market_allowlist={"moneyline", "player_shots", "player_shots_on_target"},
        )

    def test_al_fayha_source_absent_shots_is_not_called_a_lost_quote(self):
        book, samples = self.book([{"name": "Moneyline", "odds": [{"home": 2.0}]}])
        self.assertEqual(book["tracked_absent_markets"], ["player_shots", "player_shots_on_target"])
        self.assertEqual(book["player_markets"], [])
        self.assertEqual(samples, [])
        self.assertEqual(book["writer_disposition"], "direct_sqlite_lane")

    def test_returned_priced_selection_lost_before_normalized_rows(self):
        odds = [
            {"label": "Ramon Lima (1)", "hdp": 1.5, "over": 1.8},
            {"label": "Ramon Lima (2)", "hdp": 1.5, "over": 2.1},
        ]
        session = MagicMock()
        session.execute.return_value = SimpleNamespace(fetchall=lambda: [])
        rows = parse_player_market_rows(
            {"fixture_id": 19778797, "home_team_id": 1, "away_team_id": 2},
            "player_shots", odds, 4, None, session, [],
        )
        self.assertEqual(rows, [])  # Ambiguous numbered labels are rejected.
        book, samples = self.book([{"name": "Player Shots", "odds": odds}], rows)
        self.assertEqual(book["player_markets"][0]["source_priced_selections"], 2)
        self.assertEqual(book["player_markets"][0]["normalized_rows"], 0)
        self.assertEqual(samples[0]["selection_key"], "ramon_lima_over")
        self.assertEqual(samples[0]["line"], 1.5)
        self.assertEqual(samples[0]["disposition"], "not_in_normalized_rows")

    def test_mapped_and_unmapped_rows_have_distinct_dispositions(self):
        raw = [{"name": "Player Shots", "odds": [
            {"label": "Fashion Sakala", "hdp": 1.5, "over": 1.8},
        ]}]
        row = {"market_key": "player_shots", "selection_key": "fashion_sakala_over",
               "line": 1.5, "participant_id": 1452870}
        book, samples = self.book(raw, [row], bookmaker=2, owned=False)
        self.assertEqual(book["player_markets"][0]["mapped_rows"], 1)
        self.assertEqual(book["writer_disposition"], "none")
        self.assertEqual(samples, [])
        row["participant_id"] = None
        book, samples = self.book(raw, [row])
        self.assertEqual(book["player_markets"][0]["unmapped_rows"], 1)
        self.assertEqual([item["disposition"] for item in samples], ["normalized_without_player_id"])

    def test_bounded_extension_and_existing_receipt_reader(self):
        evidence = {"fixture_scope": [], "books": [], "selection_samples": [
            {"raw_label": "x" * 80} for _ in range(1000)
        ], "complete": True}
        capped = cap_offer_evidence(evidence)
        self.assertLessEqual(len(json.dumps(capped, separators=(",", ":")).encode()), OFFER_EVIDENCE_MAX_BYTES)
        self.assertTrue(capped["truncated"])
        self.assertFalse(capped["complete"])
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "p1-evidence.json.gz"
            write_observation_document(
                path, run_id="p1-20261205T120000-123", lane="p1", quotes=[],
                offer_evidence=capped,
            )
            document = load_document(path)
            self.assertEqual(validate_document(document), [])
            self.assertEqual(document["offer_evidence"], capped)

    def test_failed_or_empty_provider_response_is_explicitly_incomplete(self):
        for status in ("invalid", "empty", "missing"):
            with self.subTest(status=status):
                coverage = [{"fixture_id": 19778797, "event_id": 76638874,
                             "matching_status": "matched", "odds_response_status": status}]
                evidence = finish_offer_evidence(
                    coverage, [], [], book_total=0, selection_total=0,
                    fetch_failed=False, diagnostic_failed=False,
                )
                self.assertFalse(evidence["complete"])
                self.assertEqual(evidence["fixture_scope"][0]["odds_response_status"], status)
                self.assertEqual(evidence["books"], [])


if __name__ == "__main__":
    unittest.main()
