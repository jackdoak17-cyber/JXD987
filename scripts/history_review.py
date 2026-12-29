"""Recheck disputed history before either store is replaced."""
import hashlib
import json
from decimal import Decimal

EVENT = ("type_id", "participant_id", "player_id", "related_player_id", "player_name",
         "minute", "result", "info", "related_player_name", "extra_minute", "addition")


def provider_key(data):
    # Exclude mutable biographies and timestamps. Keep even unidentified lineups.
    def ordered(rows):
        return sorted(rows, key=lambda row: json.dumps(row, sort_keys=True))

    def stats(rows):
        return ordered([(r.get("participant_id"), r.get("team_id"), r.get("player_id"),
                         r["type_id"], r.get("data"), r.get("value")) for r in rows])

    lineups = [(r["id"], r["team_id"], r.get("player_id"), r.get("player_name"),
                r.get("type_id"), r.get("position_id"), r.get("formation_field"),
                r.get("formation_position"), r.get("jersey_number"), r.get("detailedposition"),
                r.get("position"), stats(r.get("details") or [])) for r in data["lineups"]]
    facts = [
        "history-1", data["id"], data["league_id"], data["season_id"], data["state_id"],
        data["starting_at"], data.get("length"), ordered(lineups), stats(data["statistics"]),
        ordered([(r["id"], r["meta"]["location"]) for r in data["participants"]]),
        ordered([(r["participant_id"], r["type_id"], r["score"]) for r in data["scores"]]),
        ordered([tuple(e.get(k) for k in EVENT) for e in data["events"]]),
        ordered([(p.get("type_id"), p.get("minutes"), p.get("time_added")) for p in data["periods"]]),
    ]
    return hashlib.sha256(json.dumps(facts, sort_keys=True).encode()).hexdigest()


def keeper_conflict(data):
    minutes = {}
    for row in data.get("lineups") or []:
        if not isinstance(row, dict) or str(row.get("position_id")) != "24":
            continue
        for stat in row.get("details") or []:
            if str(stat.get("type_id")) == "119":
                value = (stat.get("data") or {}).get("value")
                minutes.setdefault(row["team_id"], {})[row.get("player_id")] = int(value or 0)
    # Allow extra time and ordinary substitutions, including stoppage time.
    limit = max(120, int(data.get("length") or 90)) + 10
    return any(sum(team.values()) > limit for team in minutes.values())


def event_conflict(data):
    players = {}
    for row in data["lineups"]:
        player = row.get("player_id")
        if not player or player in players:
            return "lineup identity"
        values = {s["type_id"]: (s.get("data") or {}).get("value") for s in row.get("details") or []}
        players[player] = (row["team_id"], row.get("type_id"), values)
    entries = {e.get("player_id") for e in data["events"] if e["type_id"] == 18}
    if any(role == 12 and values.get(119) and p not in entries
           for p, (_, role, values) in players.items()):
        return "bench appearance without entry"
    for event in data["events"]:
        kind, team = event["type_id"], event.get("participant_id")
        if kind not in (14, 15, 16, 18, 19, 20, 21):
            continue
        side, _, values = players.get(event.get("player_id"), (None, None, {}))
        if not event.get("player_id") and kind in (19, 20, 21):
            continue  # unidentified bench/staff booking
        if kind == 15 and side != team and values.get(324):
            continue  # SportMonks credits the benefiting team in the event
        if side != team or not side:
            return "event identity"
        if kind == 18:
            other, role, stats = players.get(event.get("related_player_id"), (None, None, {}))
            if other != team or not values.get(119) or not stats.get(119):
                return "unsupported appearance"
            if role == 11 and abs(int(stats[119]) - int(event["minute"])) > 5:
                return "conflicting exit"
        elif not values.get({14: 52, 15: 324, 16: 52, 19: 84, 20: 83, 21: 85}[kind]):
            return "scorer or booking"
    return None


def compare(cur, data, changes=None):
    """Only run the normal importer on a disposable in-memory store after a change."""
    from sqlalchemy import create_engine
    from sqlalchemy.orm import Session
    from jxd.sync import SyncService, Base
    from scripts import export_to_supabase as export

    f = data["id"]
    sides = {p["meta"]["location"]: p["id"] for p in data["participants"]}
    scores = {s["participant_id"]: s["score"]["goals"] for s in data["scores"]
              if s.get("description") == "CURRENT"}
    cur.execute("""select league_id,season_id,home_team_id,away_team_id,home_score,away_score
                   from public.fixtures where id=%s""", (f,))
    if cur.fetchone() != (data["league_id"], data["season_id"], sides["home"], sides["away"],
                          scores.get(sides["home"]), scores.get(sides["away"])):
        return "fixture identity or score"
    engine = create_engine("sqlite://")
    try:
        Base.metadata.create_all(engine)
        with Session(engine) as session:
            SyncService(None, session)._store_fixture_raw(data, log_changes=False, full_detail=True, retain_raw=False)
            session.flush()
            local = session.connection().connection
            for table, fetch, fields in (
                ("fixture_players", export.fetch_fixture_players,
                 "team_id player_id is_starter minutes_played position_name detailed_position_name "
                 "detailed_position_code formation_field formation_position lineup_detailed_position_id "
                 "lineup_detailed_position_name lineup_detailed_position_code position_abbr"),
                ("fixture_statistics", export.fetch_fixture_statistics, "team_id type_id value"),
                ("fixture_player_statistics", export.fetch_fixture_player_statistics, "team_id player_id type_id value"),
            ):
                columns = fields.split()
                cur.execute(f"select {','.join(columns)} from public.{table} where fixture_id=%s", (f,))
                actual = cur.fetchall()
                proposed = []
                for row in fetch(local, [f]):
                    proposed.append(tuple(Decimal(str(row[k])) if k == "value" and row[k] is not None
                                          else row[k] for k in columns))
                if len(actual) != len(proposed) or set(actual) != set(proposed):
                    if changes is None:
                        return table
                    # Record counts by stat, not player identities or biographies.
                    if table == "fixture_players":
                        changes[table] = len(set(actual) ^ set(proposed))
                    else:
                        before = {r[:-1]: r[-1] for r in actual}
                        after = {r[:-1]: r[-1] for r in proposed}
                        for key in before.keys() | after.keys():
                            if before.get(key) == after.get(key):
                                continue
                            kind = ("added" if before.get(key) is None else
                                    "lost" if after.get(key) is None else "changed")
                            label = f"{table}:{key[-1]}:{kind}"
                            changes[label] = changes.get(label, 0) + 1
                        if not changes:
                            changes[table] = "row shape"
            if changes:
                return "published values differ"
    finally:
        engine.dispose()
    return None


def review(target, f, data, assessment):
    """Lock the accepted generation. Repeated unchanged conflicts are successful checks."""
    with target, target.cursor() as cur:
        cur.execute("""
            select d.accepted_snapshot_id,d.status,r.provider_key,r.disposition,r.reason,
                   r.first_seen,clock_timestamp(),operations.player_history_key(d.fixture_id),
                   r.serving_key,r.snapshot_id,r.original_key,r.original_serving,r.original_decision,r.original_reason
              from public.fixture_detail_delivery_status d
              join public.fixture_detail_snapshots s on (s.fixture_id,s.id)=(d.fixture_id,d.accepted_snapshot_id)
              join operations.player_history_review r on r.fixture_id=d.fixture_id
             where d.fixture_id=%s and s.quality_status='accepted' and d.provider_finished

             for update of d
        """, (f,))
        row = cur.fetchone()
        if not row:
            return None
        snapshot, status, prior, outcome, reason, first, now, serving, previous, accepted, baseline, initial, decision, why = row
        if data.get("id") != f or status not in ("verified", "provider_sparse"):
            raise ValueError("invalid historical identity or delivery state")
        if (not assessment.finished or not data.get("lineups") or not data.get("statistics")
                or not isinstance(data.get("events"), list) or not data.get("scores")
                or not data.get("periods")):
            # Never project a temporary incomplete read over an accepted status.
            cur.execute("""
                update public.fixture_detail_delivery_status
                   set last_attempted_at=now(), next_revalidation_at=now()+interval '1 hour'
                 where fixture_id=%s returning next_revalidation_at
            """, (f,))
            return status, cur.fetchone()[0], "incomplete"
        key = provider_key(data)
        if (key, serving, snapshot) != (prior, previous, accepted):
            first, outcome, reason = now, "checking", "changed evidence"
        elif outcome == "checking" and (now - first).total_seconds() >= 900:
            reason = ("keeper minutes" if keeper_conflict(data) else
                      "incomplete delivery" if assessment.status == "provider_pending" else
                      event_conflict(data) or compare(cur, data))
            # Never explain a new disagreement merely because it repeated.
            # Only restore an original hold when its full evidence returns.
            if (key, serving) == (baseline, initial):
                outcome, reason = decision, why
            elif decision == "matched" and not reason:
                outcome, reason = "matched", "current feed agrees"
            else:
                reason = reason or "changed independent evidence"
        cur.execute("""
            update operations.player_history_review set snapshot_id=%s,serving_key=%s,
              provider_key=%s,disposition=%s,reason=%s,first_seen=%s,checked_at=%s
             where fixture_id=%s
        """, (snapshot, serving, key, outcome, reason, first, now, f))
        cur.execute("""
            update public.fixture_detail_delivery_status
               set last_attempted_at=now(), next_revalidation_at=now()+
                 case when %s='checking' and %s<900 then interval '15 minutes' else interval '7 days' end
             where fixture_id=%s returning next_revalidation_at
        """, (outcome, (now-first).total_seconds(), f))
        return status, cur.fetchone()[0], outcome


def due_rechecks(target, leagues):
    # Read-only comparisons do not consume a projection cohort. Reserve at
    # most two places even when recent leagues fill both projection cohorts.
    with target, target.cursor() as cur:
        cur.execute("""
            select h.fixture_id
              from operations.player_history_review h
              join public.fixture_detail_delivery_status d using(fixture_id)
              join public.fixtures f on f.id=h.fixture_id
             where d.next_revalidation_at<=now() and f.league_id=any(%s)
               and d.status in ('verified','provider_sparse') and d.provider_finished
               and d.accepted_snapshot_id is not null
               and (d.next_attempt_at is null or d.next_attempt_at<=now())
               and not public.stats_fixture_is_excluded(h.fixture_id)
               and f.home_score is not null and f.away_score is not null
             order by d.next_revalidation_at,h.fixture_id limit 2
        """, (list(leagues),))
        return [row[0] for row in cur.fetchall()]


def reserve_checks(ordinary, due, limit):
    # Preserve the front of the ordinary queue. A duplicate costs one slot.
    return list(dict.fromkeys([*ordinary[:limit-len(due)], *due, *ordinary]))[:limit]
