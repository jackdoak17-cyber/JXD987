from datetime import datetime, timedelta, timezone
from pathlib import Path

from scripts.p3_stage_fixture_eligibility import event_dates_match_source


NOW = datetime(2026, 12, 12, 9, 24, tzinfo=timezone.utc)


def scope(starts):
    return {"p3_fixture_ids": list(starts),
            "canonical_p3_starting_at": {str(key): value.isoformat() for key, value in starts.items()}}


def matched(fixture_id, date):
    return {"fixture_id": fixture_id, "matching_status": "matched", "event_id": 900, "candidate_event_ids": [900],
            "event": {"date": date.isoformat(), "status": "pending"}}


def test_current_provider_event_and_small_kickoff_change_pass():
    kickoff = NOW + timedelta(days=5)
    assert event_dates_match_source(
        {"moneyline_coverage": [matched(1, kickoff + timedelta(hours=1))]}, scope({1: kickoff})
    )


def test_stale_25_hour_event_is_held_even_with_exact_team_match():
    kickoff = datetime(2026, 12, 20, 15, 30, tzinfo=timezone.utc)
    stale = datetime(2026, 12, 19, 14, tzinfo=timezone.utc)
    assert not event_dates_match_source(
        {"moneyline_coverage": [matched(19719930, stale)]}, scope({19719930: kickoff})
    )


def test_rescheduled_fixture_passes_only_after_odds_event_catches_up():
    old = NOW + timedelta(days=3)
    current = old + timedelta(days=2)
    source = scope({2: current})
    assert not event_dates_match_source({"moneyline_coverage": [matched(2, old)]}, source)
    assert event_dates_match_source({"moneyline_coverage": [matched(2, current)]}, source)


def test_doubleheader_events_must_match_each_fixture_date():
    first = NOW + timedelta(days=3)
    second = first + timedelta(days=2)
    source = scope({3: first, 4: second})
    correct = {"moneyline_coverage": [matched(3, first), matched(4, second)]}
    swapped = {"moneyline_coverage": [matched(3, second), matched(4, first)]}
    assert event_dates_match_source(correct, source)
    assert not event_dates_match_source(swapped, source)


def test_missing_schedule_or_event_date_fails_closed():
    kickoff = NOW + timedelta(days=3)
    source = scope({5: kickoff})
    assert not event_dates_match_source({"moneyline_coverage": [matched(5, kickoff)]}, {})
    assert not event_dates_match_source(
        {"moneyline_coverage": [{"fixture_id": 5, "matching_status": "matched", "event": {}}]}, source
    )
    # A provider gap has no matched event to attribute to a customer fixture.
    assert event_dates_match_source(
        {"moneyline_coverage": [{"fixture_id": 5, "matching_status": "provider_gap"}]}, source
    )
    for status in ("identity_conflict", "identity_unresolved"):
        assert not event_dates_match_source(
            {"moneyline_coverage": [{"fixture_id": 5, "matching_status": status}]}, source
        )


def test_wrapper_checks_scope_before_replay_apply_and_publish():
    wrapper = (Path(__file__).resolve().parents[1] / "scripts/vps/run_odds_p3.sh").read_text()
    assert wrapper.count("--scope-report") == 3
    assert "p3_active_conflict_retry.py" in wrapper
    assert 'APPLY_COMMAND=$(printf' in wrapper and '${ELIGIBILITY_COMMAND}' in wrapper
    assert 'VERIFICATION_HANDOFF_COMMAND' in wrapper
