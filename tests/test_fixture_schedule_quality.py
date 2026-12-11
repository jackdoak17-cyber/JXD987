from __future__ import annotations

import copy
import json
from datetime import date, datetime, timezone
from unittest.mock import Mock, patch

import pytest

from scripts import refresh_fixture_delivery as publisher


UTC = timezone.utc
NOW = datetime(2026, 12, 8, 12, tzinfo=UTC)
START = date(2026, 12, 6)
END = date(2027, 1, 21)


def fixture(fixture_id=101, league_id=8, **overrides):
    return {
        "id": fixture_id, "league_id": league_id, "season_id": 26720,
        "starting_at": datetime(2026, 12, 18, tzinfo=UTC),
        "status": "NS", "status_code": "NS", "home_team_id": 10,
        "away_team_id": 20, "home_team_name": "Home", "away_team_name": "Away",
        "league_name": "League", "home_score": None, "away_score": None,
        "home_ht_score": None, "away_ht_score": None, **overrides,
    }


def incident():
    # Recorded production identity with provider placeholder evidence.
    return fixture(19914176, 779, home_team_id=260131, away_team_id=260131,
                   home_team_name="TBC", away_team_name="TBC", league_name="Major League Soccer",
                   provider_placeholder=True, provider_participant_placeholder=True,
                   provider_observed_at=NOW)


def assess(rows):
    return publisher.classify_schedule(rows, START, END, now=NOW)


def test_real_incident_is_local_and_every_source_row_is_accounted():
    accepted, quality, duplicates = assess([fixture(), fixture(102, 82), incident()])
    assert [row["id"] for row in accepted] == [101, 102]
    assert duplicates == []
    assert quality["state"] == "degraded"
    assert quality["source_rows"] == quality["accepted_rows"] + quality["quarantined_rows"] + quality["suppressed_rows"]
    assert quality["quarantined"] == [{
        "fixture_id": 19914176, "league_id": 779, "fixture_date": "2026-12-18",
        "reason": "identical_participants", "reasons": ["identical_participants", "provider_placeholder"],
        "home_team_id": 260131, "away_team_id": 260131,
        "expected_unresolved": True,
        "kickoff_passed": False,
    }]
    assert next(scope for scope in quality["scopes"] if scope["league_id"] == 779) == {
        "league_id": 779, "fixture_date": "2026-12-18", "source_rows": 1,
        "accepted_rows": 0, "quarantined_rows": 1, "suppressed_rows": 0,
    }


def test_corrected_fixture_automatically_returns_without_blacklist():
    rows = [fixture(), incident()]
    first, q1, _ = assess(rows)
    rows[1].update(home_team_id=30, away_team_id=40, home_team_name="Resolved home", away_team_name="Resolved away",
                   provider_placeholder=False, provider_participant_placeholder=False)
    second, q2, _ = assess(rows)
    assert len(first) == 1 and len(second) == 2
    assert q2["state"] == "complete" and q2["quarantined"] == []
    assert q1["input_sha256"] != q2["input_sha256"]


def test_team_name_text_does_not_control_identity_eligibility():
    accepted, quality, _ = assess([fixture(home_team_name="TBC Athletic")])
    assert len(accepted) == 1 and quality["quarantined_rows"] == 0


def test_future_provider_placeholder_is_expected_without_fixture_id_allowlist():
    row = fixture(998877, 8, home_team_id=31, away_team_id=32,
                  home_team_name="Winner A", away_team_name="Winner B",
                  provider_placeholder=True, provider_participant_placeholder=True,
                  provider_observed_at=NOW)
    accepted, quality, _ = assess([row])
    assert accepted == []
    assert quality["quarantined"][0]["reason"] == "provider_placeholder"
    assert quality["quarantined"][0]["expected_unresolved"] is True


@pytest.mark.parametrize("change", [
    {"provider_placeholder": None},
    {"provider_participant_placeholder": None},
    {"provider_observed_at": datetime(2026, 12, 6, tzinfo=UTC)},
    {"starting_at": datetime(2026, 12, 7, tzinfo=UTC)},
])
def test_unverified_or_expired_placeholder_still_warns(change):
    row = fixture(998877, 8, home_team_id=31, away_team_id=31,
                  home_team_name="TBC", away_team_name="TBC",
                  provider_placeholder=True, provider_participant_placeholder=True,
                  provider_observed_at=NOW)
    row.update(change)
    _, quality, _ = assess([row])
    assert quality["quarantined"][0]["expected_unresolved"] is False


@pytest.mark.parametrize("missing", ["home_team_id", "away_team_id", "home_team_name", "away_team_name"])
def test_missing_required_participant_data_is_accounted(missing):
    row = fixture()
    row[missing] = None
    accepted, quality, _ = assess([row])
    assert accepted == [] and quality["quarantined_rows"] == 1


def test_optional_image_and_price_absence_does_not_remove_fixture():
    accepted, quality, _ = assess([fixture(home_team_image_path=None, league_logo=None)])
    assert len(accepted) == 1 and quality["state"] == "complete"


@pytest.mark.parametrize("changes", [
    {"status": "FT", "status_code": "FT"}, {"home_score": 0},
    {"status": "INPLAY_1ST_HALF", "status_code": "INPLAY_1ST_HALF"},
])
def test_unsafe_live_or_historical_identity_remains_failure(changes):
    row = incident()
    row.update(changes)
    with pytest.raises(RuntimeError, match="outside unscored NS quarantine"):
        assess([row])


def test_unresolved_ns_crossing_kickoff_remains_local_and_truthful():
    row = incident()
    row["starting_at"] = datetime(2026, 12, 8, 13, tzinfo=UTC)
    before, q1, _ = publisher.classify_schedule([fixture(), row], START, END, now=NOW)
    after, q2, _ = publisher.classify_schedule(
        [fixture(), row], START, END, now=datetime(2026, 12, 8, 14, tzinfo=UTC),
    )
    assert [entry["id"] for entry in before] == [entry["id"] for entry in after] == [101]
    assert not q1["quarantined"][0]["kickoff_passed"] and q2["quarantined"][0]["kickoff_passed"]
    assert row["home_score"] is None and row["away_score"] is None


def test_mass_quarantine_refuses_candidate_with_complete_diagnostic_manifest():
    rows = [fixture(index, home_team_id=index * 2, away_team_id=index * 2 + 1) for index in range(1, 201)]
    rows += [fixture(900 + index, home_team_id=260131, away_team_id=260131) for index in range(3)]
    with pytest.raises(RuntimeError, match="quarantine limit") as caught:
        assess(rows)
    assert caught.value.schedule_quality["quarantined_rows"] == 3
    assert len(caught.value.schedule_quality["quarantined"]) == 3


def test_whole_unresolved_playoff_scope_does_not_block_other_leagues():
    rows = [fixture(), fixture(102, 82)]
    for index in range(8):
        row = incident()
        row["id"] += index
        rows.append(row)
    accepted, quality, _ = assess(rows)
    assert {row["id"] for row in accepted} == {101, 102}
    assert quality["quarantined_rows"] == 8
    scope = next(scope for scope in quality["scopes"] if scope["league_id"] == 779)
    assert scope["accepted_rows"] == 0 and scope["quarantined_rows"] == scope["source_rows"] == 8


def test_mass_placeholder_corruption_still_has_explicit_scope_bound():
    rows = []
    for index in range(publisher.MAX_UNRESOLVED_PLACEHOLDERS_PER_SCOPE + 1):
        row = incident()
        row["id"] += index
        rows.append(row)
    with pytest.raises(RuntimeError, match="quarantine limit"):
        assess(rows)


def test_hidden_and_exact_duplicate_rows_are_separately_accounted():
    rows = [fixture(), fixture(102), fixture(103, status="POST", status_code="POST")]
    accepted, quality, duplicates = assess(rows)
    assert len(accepted) == 1 and len(duplicates) == 1
    assert quality["quarantined_rows"] == 0 and quality["suppressed_rows"] == 2
    assert {item["reason"] for item in quality["suppressed"]} == {"duplicate", "hidden_status"}
    assert quality["scopes"][0]["source_rows"] == 3


def test_changed_rejection_facts_change_noop_even_with_same_accepted_schedule():
    accepted, quality, _ = assess([fixture(), incident()])
    changed = copy.deepcopy(quality)
    changed["quarantined"][0]["away_team_id"] = None
    first = publisher.semantic_projection_fingerprint(accepted, [], START, END, [8, 779], schedule_quality=quality)
    second = publisher.semantic_projection_fingerprint(accepted, [], START, END, [8, 779], schedule_quality=changed)
    assert not publisher.fingerprints_match(first, second)
    assert assess([incident(), fixture()])[1] == quality


def test_unknown_loss_is_refused_and_evidenced_reschedule_is_allowed():
    cursor = Mock()
    cursor.fetchall.side_effect = [[(101,), (102,)], []]
    with pytest.raises(RuntimeError, match="lost previously published identities"):
        publisher.validate_schedule_continuity(cursor, [fixture()], {}, START, END, [8])
    cursor.fetchall.side_effect = [[(101,), (102,)], [(102, datetime(2027, 2, 1, tzinfo=UTC), "NS", "NS", 8)]]
    publisher.validate_schedule_continuity(cursor, [fixture()], {}, START, END, [8])


def test_failure_report_is_written_without_replacing_original_exception(tmp_path):
    output = tmp_path / "failure.json"
    error = RuntimeError("original failure")
    error.fixture_delivery_report = {"published": False, "stage": "schedule_write", "schedule_quality": assess([incident()])[1]}
    with patch.object(publisher, "run", side_effect=error), patch("sys.argv", ["publisher", "--report-out", str(output)]):
        with pytest.raises(RuntimeError, match="original failure"):
            publisher.main()
    assert json.loads(output.read_text())["schedule_quality"]["quarantined_rows"] == 1


def test_source_lookup_preserves_missing_dimensions_for_classification():
    cursor = Mock()
    cursor.description = []
    cursor.fetchall.return_value = []
    publisher.source_fixtures(cursor, START, END, [8])
    sql = cursor.execute.call_args.args[0].lower()
    assert "left join public.teams ht" in sql and "left join public.teams at" in sql

