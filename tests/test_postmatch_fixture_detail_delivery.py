from __future__ import annotations

import sqlite3
from datetime import datetime, timedelta, timezone

import pytest

from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

from jxd.models import Base, Fixture, FixturePlayer, FixturePlayerStatistic, FixtureStatistic
from jxd.sync import SyncService
from scripts.postmatch_fixture_detail_delivery import (
    AcceptedFixtureKeys,
    DetailSnapshot,
    accepted_key_recheck,
    assess_provider_payload,
    build_parser,
    candidate_fixture_ids,
    compare_snapshots,
    DERIVED_STAT_TYPE_IDS,
    delivery_reason_code,
    ensure_ledger,
    grouped_key_loss,
    iso,
    is_non_competitive_provider_assessment,
    provider_fixture_keys,
    source_engine,
    source_ready,
    publish_delivery_status,
    stable_provider_sparse_assessment,
    TRACKED_TEAM_STAT_TYPES,
)
from jxd.sync import _extract_stat_value


def provider_payload(*, include_big_chances: bool = True) -> dict:
    stats = []
    for team_id in (101, 202):
        for type_id in (42, 45, 56, 57, 78, 83, 84, 85, 86, 100, 109):
            stats.append({"participant_id": team_id, "type_id": type_id, "data": {"value": 1}})
        if include_big_chances:
            stats.append({"participant_id": team_id, "type_id": 581, "data": {"value": 1}})
    return {
        "id": 9001,
        "state": {"short_name": "FT"},
        "participants": [{"id": 101}, {"id": 202}],
        "statistics": stats,
        "lineups": [
            {"team_id": 101, "player_id": 11, "details": [{"type_id": 119, "data": {"value": 90}}]},
            {"team_id": 202, "player_id": 22, "details": [{"type_id": 119, "data": {"value": 90}}]},
        ],
    }


def test_accepted_keys_count_numeric_zero_and_spot_equal_count_replacements() -> None:
    accepted = AcceptedFixtureKeys(1, (9001, 8, 28083), frozenset({101, 202}), frozenset(), home_away=(101, 202))
    payload = dict(provider_payload(), league_id=8, season_id=28083)
    payload["participants"] = [
        {"id": 101, "meta": {"location": "home"}}, {"id": 202, "meta": {"location": "away"}},
    ]
    payload["lineups"][0]["details"].extend({"type_id": kind, "data": {"value": 0}} for kind in (10, 11))
    baseline = frozenset(provider_fixture_keys(payload, accepted))
    assert ("player", 101, 11, 10) in baseline
    payload["lineups"][0]["details"][-2:] = [
        {"type_id": 12, "data": {"value": 4}},
        {"type_id": 13, "data": {"value": 5}},
    ]
    updated = provider_fixture_keys(payload, accepted)
    assert len(updated) == len(baseline)
    assert grouped_key_loss(baseline, baseline - updated)
    assert not grouped_key_loss(baseline, {("team", 101, 0, 78)})
    assert grouped_key_loss(baseline, {("team", 101, 0, 78), ("team", 202, 0, 78)})
    assert grouped_key_loss(baseline, {("lineup", 101, 11, 0)})
    assert provider_fixture_keys(dict(payload, season_id=0), accepted) is None
    payload["participants"][1]["meta"]["location"] = "home"
    assert provider_fixture_keys(payload, accepted) is None


def test_accepted_loss_requires_distinct_due_observations_and_preserves_independent_fixture() -> None:
    with sqlite3.connect(":memory:") as source:
        ensure_ledger(source)
        baseline = frozenset({("team", team, 0, kind) for team in (101, 202) for kind in (45, 83, 84)})
        accepted = AcceptedFixtureKeys(101, (9001, 8, 28083), frozenset({101, 202}), baseline)
        started = datetime(2026, 12, 22, tzinfo=timezone.utc)
        missing = {key for key in baseline if key[-1] != 45}

        def check(minute: int, provider_keys: set | None = missing):
            return accepted_key_recheck(source, 9001, accepted, provider_keys, started + timedelta(minutes=minute))

        assert check(0)[0] == iso(started + timedelta(minutes=15))
        assert check(1) == check(14)
        assert check(15)[0] == iso(started + timedelta(hours=1))
        assert check(60)[0] == iso(started + timedelta(hours=3))
        assert check(179)
        # Another fixture has an independent upsert/hold decision.
        assert accepted_key_recheck(source, 9002, accepted, set(baseline), started) is None
        assert check(180) is None
        assert check(181, None)
        assert check(182, missing)[0] == iso(started + timedelta(minutes=197))
        assert check(183, set(baseline)) is None
        assert check(184)[0] == iso(started + timedelta(minutes=199))
        changed = {key for key in baseline if key[-1] != 83}
        assert check(199, changed)[0] == iso(started + timedelta(minutes=214))


def test_changed_accepted_hold_only_updates_scoped_retry_metadata() -> None:
    source = sqlite3.connect(":memory:")
    source.row_factory = sqlite3.Row
    source.execute("create table fixtures (id integer primary key, league_id integer, season_id integer)")
    source.execute("insert into fixtures values (9001, 8, 28083), (9002, 8, 28083)")
    ensure_ledger(source)
    source.execute("""
        insert into fixture_detail_deliveries
          (fixture_id, status, first_seen_at, updated_at, accepted_snapshot_id, last_normalized_hash)
        values (9001,'provider_pending','2026-12-22','2026-12-22',101,'candidate')
    """)
    source.execute("""
        insert into fixture_accepted_key_rechecks values (9001, 101, 'lost', 1, '2026-12-22', '2026-12-22T01:00:00Z')
    """)

    class Target:
        rowcount = 1
        statements = []

        def cursor(self):
            return self

        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def execute(self, statement, params):
            self.statements.append((statement, params))

        def commit(self):
            pass

    target = Target()
    publish_delivery_status("postgres://unused", source, 9001, target_conn=target)
    [(statement, params)] = target.statements
    assert "set next_attempt_at = %s::timestamptz, reason_code = %s" in statement
    assert "where fixture_id = %s and accepted_snapshot_id = %s" in statement
    assert params == ("2026-12-22T01:00:00Z", "provider_pending_shrink", 9001, 101)
    source.close()


def test_provider_assessment_distinguishes_ready_sparse_and_pending() -> None:
    assert assess_provider_payload(provider_payload()).status == "ready"
    assert assess_provider_payload(provider_payload(include_big_chances=False)).status == "provider_sparse"
    pending = provider_payload()
    pending["state"] = {"short_name": "NS"}
    assert assess_provider_payload(pending).status == "provider_pending"


def test_delivery_reason_code_is_stable_and_machine_readable() -> None:
    assert delivery_reason_code("provider_pending", "optional provider metrics are absent") == "provider_pending_optional_metrics"
    assert delivery_reason_code("provider_pending", "provider lineup/player identity detail incomplete") == "provider_pending_identity"
    assert delivery_reason_code("provider_pending", "provider detail collection shrank") == "provider_pending_shrink"
    assert delivery_reason_code("export_failed", "insert failed: foreign key violation") == "dependency_missing"
    assert delivery_reason_code("export_failed", "database connection failed") == "export_failed"
    assert delivery_reason_code("excluded", "Cup identity is excluded") == "excluded"
    assert delivery_reason_code("excluded", "SportMonks returned no fixture data") == "provider_unavailable"


def test_derived_stat_types_are_excluded_from_provider_shrink_counts() -> None:
    assert DERIVED_STAT_TYPE_IDS == {200001, 200010, 200011, 200012, 200013}


def test_provider_assessment_accepts_valid_fixture_with_optional_metric_gaps() -> None:
    payload = provider_payload()
    payload["statistics"] = [
        row for row in payload["statistics"]
        if row["type_id"] not in {78, 100, 109, 581}
    ]
    assessment = assess_provider_payload(payload)
    assert assessment.status == "provider_sparse"
    assert assessment.missing_team_stat_type_ids["101"] == [78, 100, 109, 581]
    assert assessment.missing_team_stat_type_ids["202"] == [78, 100, 109, 581]


def test_provider_assessment_accepts_fixture_without_team_stat_rows() -> None:
    payload = provider_payload()
    payload["statistics"] = [
        row for row in payload["statistics"] if row["participant_id"] == 101 and row["type_id"] == 45
    ]
    assert assess_provider_payload(payload).status == "provider_sparse"


def test_provider_assessment_requires_detail_structure() -> None:
    payload = provider_payload()
    payload["lineups"] = []
    assessment = assess_provider_payload(payload)
    assert assessment.status == "provider_pending"
    assert assessment.error == "provider lineup/player identity detail incomplete for team ids 101,202"


def test_provider_assessment_rejects_lineups_without_player_identity() -> None:
    payload = provider_payload()
    payload["lineups"][0]["player_id"] = None
    assessment = assess_provider_payload(payload)
    assert assessment.status == "provider_pending"
    assert assessment.error == "provider lineup/player identity detail incomplete for team ids 101"


def test_stable_incomplete_player_identity_becomes_provider_sparse() -> None:
    payload = provider_payload()
    payload["lineups"][0]["player_id"] = None
    assessment = assess_provider_payload(payload)
    assert stable_provider_sparse_assessment(assessment, 1) is None
    terminal = stable_provider_sparse_assessment(assessment, 2)
    assert terminal is not None
    assert terminal.status == "provider_sparse"
    assert "identical finished payloads" in (terminal.error or "")


def test_sparse_confirmation_is_due_after_bounded_delay() -> None:
    from datetime import datetime, timezone

    from scripts.postmatch_fixture_detail_delivery import (
        stable_confirmation_due,
        stable_confirmation_time,
    )

    now = datetime(2026, 9, 9, 4, 0, tzinfo=timezone.utc)
    attempted = "2026-09-09T03:45:00Z"
    assert stable_confirmation_due(
        "provider_pending",
        "provider_pending_optional_metrics",
        1,
        attempted,
        now,
    )
    assert not stable_confirmation_due(
        "provider_pending",
        "provider_pending_structure",
        1,
        attempted,
        now,
    )
    assert not stable_confirmation_due(
        "provider_pending",
        "provider_pending_optional_metrics",
        2,
        attempted,
        now,
    )
    assert stable_confirmation_time(now) == "2026-09-09T04:15:00Z"


def test_jef_changed_response_resets_the_full_confirmation_wait() -> None:
    """The 06:24 revision cannot borrow the 06:07 observation's age."""
    from datetime import datetime, timezone

    from scripts.postmatch_fixture_detail_delivery import (
        stable_confirmation_due,
        stable_confirmation_time,
    )

    first = datetime(2026, 12, 5, 6, 7, 30, tzinfo=timezone.utc)
    changed = datetime(2026, 12, 5, 6, 24, 12, tzinfo=timezone.utc)
    assert stable_confirmation_time(first) == "2026-12-05T06:22:30Z"
    assert stable_confirmation_time(changed) == "2026-12-05T06:39:12Z"
    assert not stable_confirmation_due(
        "provider_pending", "provider_pending_optional_metrics", 1,
        "2026-12-05T06:24:12Z", datetime(2026, 12, 5, 6, 37, 10, tzinfo=timezone.utc),
    )
    assert stable_confirmation_due(
        "provider_pending", "provider_pending_optional_metrics", 1,
        "2026-12-05T06:24:12Z", datetime(2026, 12, 5, 6, 40, 28, tzinfo=timezone.utc),
    )
    assert not stable_confirmation_due(
        "verified", "provider_pending_optional_metrics", 1,
        "2026-12-05T06:24:12Z", datetime(2026, 12, 5, 6, 40, 28, tzinfo=timezone.utc),
    )


def test_only_explicit_non_competitive_provider_status_is_excluded() -> None:
    abandoned = provider_payload()
    abandoned["state"] = {"short_name": "ABAN"}
    assert is_non_competitive_provider_assessment(assess_provider_payload(abandoned))

    in_progress = provider_payload()
    in_progress["state"] = {"short_name": "1ST"}
    assert not is_non_competitive_provider_assessment(assess_provider_payload(in_progress))


def test_provider_assessment_prefers_canonical_state_over_short_name() -> None:
    penalties = provider_payload()
    penalties["state"] = {
        "state": "FT_PEN",
        "short_name": "FTP",
        "developer_name": "FT_PEN",
    }
    assessment = assess_provider_payload(penalties)
    assert assessment.fixture_status == "FT_PEN"
    assert assessment.finished
    assert assessment.status == "ready"


def test_documented_short_state_aliases_are_classified_safely() -> None:
    penalties = provider_payload()
    penalties["state"] = {"short_name": "FTP"}
    assert assess_provider_payload(penalties).finished

    for short_name in ("CANC", "POST", "AWAR"):
        payload = provider_payload()
        payload["state"] = {"short_name": short_name}
        assert is_non_competitive_provider_assessment(assess_provider_payload(payload))


def test_provider_revision_hash_is_stable_for_collection_order() -> None:
    from scripts.postmatch_fixture_detail_delivery import normalized_provider_hash, provider_payload_hash

    first = provider_payload()
    second = provider_payload()
    first["periods"] = [
        {"id": 2, "sort_order": 2, "type_id": 2, "ended": 1730000000},
        {"id": 1, "sort_order": 1, "type_id": 1, "ended": 1729997000},
    ]
    second["periods"] = list(reversed(first["periods"]))
    second["statistics"] = list(reversed(second["statistics"]))
    second["lineups"] = list(reversed(second["lineups"]))
    assert provider_payload_hash(first) != provider_payload_hash(second)
    assert normalized_provider_hash(first) == normalized_provider_hash(second)


def test_bulk_reconciler_revision_hash_is_compatible_with_period_evidence() -> None:
    from scripts.postmatch_fixture_detail_delivery import normalized_provider_hash

    # Adding timing evidence to the bulk response must not recapture unchanged
    # leaderboard facts or move an accepted fixture out of Last X.
    payload = provider_payload()
    payload["periods"] = [{"id": 2, "sort_order": 2, "ended": 1730000000}]
    assert normalized_provider_hash(payload) == normalized_provider_hash(provider_payload()) == (
        "cfb74b51e55c3962b81375c166024556c3b306e9db2ccc1a2c8366b7891fb68c"
    )


@pytest.mark.parametrize(
    ("ledger_status", "normalized_hash", "expected_serving_status"),
    [
        ("running", "accepted-hash", "provider_sparse"),
        ("failed", "accepted-hash", "provider_sparse"),
        ("provider_pending", "accepted-hash", "provider_sparse"),
        ("running", "changed-hash", "running"),
    ],
)
def test_accepted_fixture_stays_readable_during_unchanged_recheck_and_retry(
    ledger_status: str, normalized_hash: str, expected_serving_status: str,
) -> None:
    source = sqlite3.connect(":memory:")
    source.row_factory = sqlite3.Row
    source.execute("create table fixtures (id integer primary key, league_id integer, season_id integer)")
    source.execute("insert into fixtures values (9001, 8, 28083)")
    ensure_ledger(source)
    source.execute(
        "insert into fixture_detail_deliveries "
        "(fixture_id,league_id,season_id,status,first_seen_at,updated_at,"
        "provider_finished,accepted_snapshot_id,last_normalized_hash) "
        "values (9001,8,28083,?,'2026-12-03T00:00:00Z',"
        "'2026-12-04T16:24:51Z',1,292236,?)",
        (ledger_status, normalized_hash),
    )

    class TargetCursor:
        def __init__(self) -> None:
            self.projected_status: str | None = None
            self.previous: tuple[str] | None = None

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        def execute(self, sql: str, params: tuple) -> None:
            if "select existing.status" in sql.lower():
                self.previous = ("provider_sparse",) if params[-1] == "accepted-hash" else None
            elif "insert into public.fixture_detail_delivery_status" in sql.lower():
                self.projected_status = params[3]

        def fetchone(self):
            return self.previous

    class TargetConnection:
        def __init__(self) -> None:
            self.cursor_instance = TargetCursor()

        def cursor(self):
            return self.cursor_instance

        def commit(self) -> None:
            pass

        def rollback(self) -> None:
            pass

    target = TargetConnection()
    publish_delivery_status("unused", source, 9001, target_conn=target)
    assert target.cursor_instance.projected_status == expected_serving_status


def test_player_stat_parser_preserves_decimal_ratings() -> None:
    assert str(_extract_stat_value({"value": "7.85"})) == "7.85"
    assert _extract_stat_value({"value": "7"}) == 7


def test_source_ready_requires_player_detail_for_each_team() -> None:
    assessment = assess_provider_payload(provider_payload())
    team_types = {str(team_id): sorted(TRACKED_TEAM_STAT_TYPES) for team_id in (101, 202)}
    team_values = {f"{team_id}:{type_id}": 1 for team_id in (101, 202) for type_id in TRACKED_TEAM_STAT_TYPES}
    incomplete = DetailSnapshot(
        fixture_id=9001,
        team_stat_count=len(team_values),
        player_stat_count=1,
        lineup_count=2,
        team_stat_types=team_types,
        team_stat_values=team_values,
        player_stat_values={"11:101:119": 90},
        lineup_values={"11:101": (True, 90), "22:202": (True, 90)},
    )
    assert not source_ready(incomplete, assessment)

    complete = DetailSnapshot(
        **{**incomplete.__dict__, "player_stat_count": 2, "player_stat_values": {"11:101:119": 90, "22:202:119": 90}}
    )
    assert source_ready(complete, assessment)


def test_candidate_selection_is_due_and_does_not_require_local_scores() -> None:
    conn = sqlite3.connect(":memory:")
    conn.execute("create table fixtures (id integer, league_id integer, starting_at text)")
    conn.execute("insert into fixtures values (1, 8, datetime('now', '-4 hours'))")
    conn.execute("insert into fixtures values (2, 8, datetime('now', '-3 hours'))")
    conn.execute("alter table fixtures add column status text")
    conn.execute("alter table fixtures add column status_code text")
    ensure_ledger(conn)
    conn.execute(
        "insert into fixture_detail_deliveries(fixture_id,league_id,status,first_seen_at,next_attempt_at,updated_at) "
        "values (2,8,'verified','2020-01-01T00:00:00Z',null,'2020-01-01T00:00:00Z')"
    )
    conn.commit()
    # A verified fixture is revalidated when it has no prior schedule.
    assert candidate_fixture_ids(conn, [8], 72, 10) == [1, 2]


def test_candidate_selection_prioritizes_recent_fixtures_over_old_revalidation() -> None:
    conn = sqlite3.connect(":memory:")
    conn.execute("create table fixtures (id integer, league_id integer, starting_at text)")
    conn.execute("insert into fixtures values (1, 8, datetime('now', '-20 days'))")
    conn.execute("insert into fixtures values (2, 8, datetime('now', '-3 hours'))")
    conn.execute("alter table fixtures add column status text")
    conn.execute("alter table fixtures add column status_code text")
    ensure_ledger(conn)
    conn.execute(
        "insert into fixture_detail_deliveries(fixture_id,league_id,status,first_seen_at,next_revalidation_at,updated_at) "
        "values (1,8,'verified','2020-01-01T00:00:00Z','2020-01-02T00:00:00Z','2020-01-01T00:00:00Z')"
    )
    conn.commit()

    assert candidate_fixture_ids(conn, [8], 72, 1) == [2]


def test_candidate_selection_does_not_leave_confirmation_behind_long_backoff() -> None:
    conn = sqlite3.connect(":memory:")
    conn.execute("create table fixtures (id integer, league_id integer, starting_at text)")
    conn.execute("insert into fixtures values (1, 8, datetime('now', '-3 hours'))")
    conn.execute("alter table fixtures add column status text")
    conn.execute("alter table fixtures add column status_code text")
    ensure_ledger(conn)
    conn.execute(
        "insert into fixture_detail_deliveries("
        "fixture_id,league_id,status,reason_code,stable_fetch_count,first_seen_at,"
        "last_attempted_at,next_attempt_at,updated_at) "
        "values (1,8,'provider_pending','provider_pending_optional_metrics',1,"
        "datetime('now', '-2 hours'),datetime('now', '-16 minutes'),"
        "datetime('now', '+23 hours'),datetime('now', '-16 minutes'))"
    )
    conn.commit()

    assert candidate_fixture_ids(conn, [8], 72, 10) == [1]


def test_candidate_selection_rechecks_expired_exclusion_outside_recent_window() -> None:
    conn = sqlite3.connect(":memory:")
    conn.execute("create table fixtures (id integer, league_id integer, starting_at text)")
    conn.execute("insert into fixtures values (1, 8, datetime('now', '-20 days'))")
    conn.execute("alter table fixtures add column status text")
    conn.execute("alter table fixtures add column status_code text")
    ensure_ledger(conn)
    conn.execute(
        "insert into fixture_detail_deliveries("
        "fixture_id,league_id,status,first_seen_at,next_attempt_at,updated_at) "
        "values (1,8,'excluded',datetime('now', '-20 days'),"
        "datetime('now', '-1 minute'),datetime('now', '-7 days'))"
    )
    conn.commit()

    assert candidate_fixture_ids(conn, [8], 72, 10) == [1]


def test_source_engine_uses_configured_busy_timeout(tmp_path, monkeypatch) -> None:
    monkeypatch.setenv("JXD_SQLITE_BUSY_TIMEOUT_SECONDS", "12.5")
    engine = source_engine(str(tmp_path / "source.sqlite"))
    try:
        with engine.connect() as connection:
            timeout_ms = connection.exec_driver_sql("pragma busy_timeout").scalar_one()
        assert timeout_ms == 12_500
    finally:
        engine.dispose()


def test_batch_projection_flag_is_explicit() -> None:
    assert build_parser().parse_args([]).batch_projection is False
    assert build_parser().parse_args(["--batch-projection"]).batch_projection is True


def test_snapshot_comparison_reports_value_and_row_differences() -> None:
    source = DetailSnapshot(
        fixture_id=1,
        team_stat_count=1,
        player_stat_count=1,
        lineup_count=1,
        team_stat_types={"1": [42]},
        team_stat_values={"1:42": 5},
        player_stat_values={"10:1:119": 90},
        lineup_values={"10:1": (True, 90)},
    )
    target = DetailSnapshot(
        fixture_id=1,
        team_stat_count=1,
        player_stat_count=0,
        lineup_count=0,
        team_stat_types={"1": [42]},
        team_stat_values={"1:42": 4},
        player_stat_values={},
        lineup_values={},
    )
    problems = compare_snapshots(source, target)
    assert any("team-stat values differ" in problem for problem in problems)
    assert any("player-stat parity differs" in problem for problem in problems)
    assert any("lineup parity differs" in problem for problem in problems)


def test_lineup_only_storage_preserves_player_statistics(tmp_path) -> None:
    engine = create_engine(f"sqlite:///{tmp_path / 'source.sqlite'}", future=True)
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine, future=True)
    session = Session()
    session.add(Fixture(id=9001, home_team_id=101, away_team_id=202))
    session.add(FixturePlayerStatistic(fixture_id=9001, player_id=11, team_id=101, type_id=119, code="minutes", value=90))
    session.add(FixturePlayer(fixture_id=9001, player_id=11, team_id=101, minutes_played=90))
    session.add(FixtureStatistic(fixture_id=9001, team_id=101, type_id=42, code="shots", value=5, location="home"))
    session.commit()

    service = SyncService(client=object(), session=session)
    lightweight = provider_payload()
    lightweight.pop("statistics")
    service._store_fixture_raw(lightweight, full_detail=False)
    session.commit()

    assert session.query(FixturePlayerStatistic).filter_by(fixture_id=9001, player_id=11, type_id=119).count() >= 1
    assert session.query(FixtureStatistic).filter_by(fixture_id=9001).count() == 1
    session.close()


def test_compact_fixture_detail_storage_keeps_export_fields_without_raw_payloads(tmp_path) -> None:
    engine = create_engine(f"sqlite:///{tmp_path / 'source.sqlite'}", future=True)
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine, future=True)
    session = Session()

    payload = provider_payload()
    payload["placeholder"] = True
    payload["participants"][0]["placeholder"] = True
    payload["scores"] = [
        {"description": "1ST_HALF", "score": {"participant": "home", "goals": 1}},
        {"description": "1ST_HALF", "score": {"participant": "away", "goals": 0}},
    ]
    service = SyncService(client=object(), session=session)
    service._store_fixture_raw(payload, full_detail=True, retain_raw=False)
    session.commit()

    fixture = session.get(Fixture, 9001)
    assert fixture is not None
    assert fixture.extra["scores"] == payload["scores"]
    assert fixture.extra["placeholder"] is True
    assert fixture.extra["participants"][0]["placeholder"] is True
    assert fixture.extra["_provider_observed_at"]
    from scripts.export_to_supabase import extract_placeholder_evidence
    assert extract_placeholder_evidence(fixture.extra)["provider_participant_placeholder"] is True
    assert all(row.extra is None for row in session.query(FixturePlayer).filter_by(fixture_id=9001))
    assert all(
        row.extra is None
        for row in session.query(FixturePlayerStatistic).filter_by(fixture_id=9001)
    )
    assert all(
        row.extra is None or row.extra.get("source") == "derived"
        for row in session.query(FixtureStatistic).filter_by(fixture_id=9001)
    )
    session.close()


def test_lineup_detail_store_keeps_valued_and_null_provider_rows_after_retry(tmp_path) -> None:
    engine = create_engine(f"sqlite:///{tmp_path / 'source.sqlite'}", future=True)
    Base.metadata.create_all(engine)
    session = sessionmaker(bind=engine, future=True)()
    payload = provider_payload()
    payload["lineups"][0]["details"] = [
        {"type_id": 119, "data": {"value": 90}},
        {"type_id": 120, "data": {}},
    ]
    service = SyncService(client=object(), session=session)
    for expected in (90, 45):
        payload["lineups"][0]["details"][0]["data"]["value"] = expected
        service._store_fixture_raw(payload, full_detail=True, retain_raw=False)
        session.commit()
        values = {
            row.type_id: row.value
            for row in session.query(FixturePlayerStatistic).filter_by(fixture_id=9001, player_id=11)
            if row.type_id in (119, 120)
        }
        assert values == {119: expected, 120: None}
    session.close()


@pytest.mark.parametrize("last_value", [None, 45])
@pytest.mark.parametrize("retain_raw", [False, True])
def test_lineup_detail_mixed_duplicate_order_preserves_last_row(
    tmp_path, last_value: int | None, retain_raw: bool
) -> None:
    engine = create_engine(f"sqlite:///{tmp_path / 'source.sqlite'}", future=True)
    Base.metadata.create_all(engine)
    session = sessionmaker(bind=engine, future=True)()
    payload = provider_payload()
    valued = {"type_id": 119, "data": {"value": 45}}
    null = {"type_id": 119, "data": {}}
    details = [valued, null] if last_value is None else [null, valued]
    payload["lineups"][0]["details"] = details
    service = SyncService(client=object(), session=session)
    service._store_fixture_raw(payload, full_detail=True, retain_raw=retain_raw)
    session.commit()
    session.expire_all()
    rows = session.query(FixturePlayerStatistic).filter_by(
        fixture_id=9001, player_id=11, type_id=119
    ).all()
    assert len(rows) == 1
    assert rows[0].value == last_value
    assert rows[0].extra == (details[-1] if retain_raw else None)
    session.close()
