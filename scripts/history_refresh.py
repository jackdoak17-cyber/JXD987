"""Bounded historical comparisons. This process has no publication path."""
import json
import os
import sys
import time
from collections import Counter
from datetime import timedelta

from scripts.history_review import compare, event_conflict, keeper_conflict, provider_key


def decision(now, prior, key, reason, blocked, days):
    """Confirmation describes the provider, never permission to replace facts."""
    if blocked:
        return "held", blocked, now + timedelta(days=days)
    if not reason:
        return "same", "agrees", now + timedelta(days=days)
    if prior and prior[0] == key:
        due = prior[1] + timedelta(hours=24)
        if now >= due:
            return "confirmed", reason, now + timedelta(days=days)
        return "checking", reason, due
    return "checking", reason, now + timedelta(hours=24)


def choose(cur, leagues):
    # Limit confirmations to two. Both age bands progress even with a backlog.
    cur.execute("""
        with due as (
          select fixture_id,season_id,snapshot_id,cadence,due_at,
                 case when outcome='checking' then 0 else cadence end lane
          from operations.history_rotation
          where league_id=any(%s) and due_at<=now() and probe_at is null
        ), spread as (
          select *,row_number() over(partition by lane,season_id order by due_at,fixture_id) turn
          from due
        ), ranked as (
          select *,row_number() over(partition by lane order by turn,due_at,fixture_id) rn
          from spread
        )
        select fixture_id,season_id,snapshot_id,cadence from ranked
        where lane<>0 or rn<=2
        order by (rn=1) desc,(lane=0) desc,turn,due_at,fixture_id limit 5
    """, (leagues,))
    rows = cur.fetchall()
    cur.execute("""
        select season_id,array_agg(fixture_id order by fixture_id) from operations.history_rotation
        where probe_at<=now() and league_id=any(%s)
        group by season_id order by min(probe_at),season_id limit 1
    """, (leagues,))
    probe = cur.fetchone()
    if not probe:
        return rows, None, []
    # A separate accessible match acts as a control for failed season probes.
    season, ids = probe
    return rows[:2], season, sorted({ids[0], ids[len(ids)//2], ids[-1]})


def observe(db, row, data):
    from scripts.postmatch_fixture_detail_delivery import (
        accepted_fixture_keys, assess_provider_payload, provider_fixture_keys,
    )
    f, season, snapshot, days = row
    changes = {}
    with db, db.cursor() as cur:
        cur.execute("set transaction isolation level repeatable read read only")
        cur.execute("set local statement_timeout='3s'")
        cur.execute("""
            select now(), operations.player_history_key(fixture_id),serving_key,provider_key,
                   checked_at,outcome,exists(select from operations.historical_player_repairs where fixture_id=%s)
              from operations.history_rotation where fixture_id=%s and snapshot_id=%s
        """, (f,f,snapshot))
        current = cur.fetchone()
        if not current:
            return "stale"
        now, version, previous, old_key, checked, outcome, protected = current
        prior = (old_key, checked) if previous == version and outcome in ("checking", "confirmed") else None
        key = None
        result, reason, due = "missing", "omitted from batch", now + timedelta(days=7)
        if data:
            result, reason, due = "incomplete", "incomplete response", now + timedelta(days=1)
            assessment = assess_provider_payload(data)
            baseline = accepted_fixture_keys(db, f)
            keys = provider_fixture_keys(data, baseline) if baseline else None
            if (keys and assessment.finished and assessment.status in ("ready","provider_sparse")
                    and data.get("periods") and data.get("scores") and isinstance(data.get("events"), list)):
                key = provider_key(data)
                reason = compare(cur, data, changes)
                blocked = ("protected repair" if protected else
                           "keeper minutes" if keeper_conflict(data) else
                           "lost facts" if baseline.keys - keys else
                           "fixture identity or score" if reason == "fixture identity or score" else
                           event_conflict(data))
                result, reason, due = decision(now, prior, key, reason, blocked, days)
    return save(db, f, snapshot, version, key, result, reason, due, changes)


def save(db, f, snapshot, version, key, result, reason, due, changes):
    # Receipt only. Do not advance either delivery ledger or publish a reply.
    with db, db.cursor() as cur:
        cur.execute("set local statement_timeout='3s'")
        cur.execute("""
          insert into operations.history_refresh as old
            (fixture_id,snapshot_id,serving_key,provider_key,outcome,reason,next_at,
             changes,checked_at,first_checked_at,failures)
          select fixture_id,snapshot_id,%s,%s,%s,%s,%s,%s::jsonb,
                 case when %s then now() end,case when %s then now() end,%s
            from operations.history_rotation where fixture_id=%s and snapshot_id=%s
             and operations.player_history_key(fixture_id)=%s and due_at<=now()
          on conflict(fixture_id) do update set
            snapshot_id=excluded.snapshot_id, serving_key=excluded.serving_key,
            provider_key=excluded.provider_key, outcome=excluded.outcome,reason=excluded.reason,
            next_at=case when excluded.checked_at is null and old.snapshot_id=excluded.snapshot_id then
              now()+case when old.failures>=3 then interval '90 days'
                         when old.failures=2 then interval '30 days'
                         when old.failures=1 then interval '7 days'
                         else excluded.next_at-now() end else excluded.next_at end,
            failures=case when excluded.checked_at is not null then 0
                          when old.snapshot_id=excluded.snapshot_id then old.failures+1 else 1 end,
            observed_at=now(),changes=excluded.changes,
            first_checked_at=coalesce(old.first_checked_at,excluded.first_checked_at),
            checked_at=coalesce(excluded.checked_at,
                      case when old.snapshot_id=excluded.snapshot_id then old.checked_at end)
        """, (version,key,result,reason,due,json.dumps(changes),bool(key),bool(key),int(not key),f,snapshot,version))
        return result if cur.rowcount else "stale"


def run(db, leagues, fetch):
    with db, db.cursor() as cur:
        cur.execute("set local statement_timeout='4s'")
        cur.execute("""
          select exists(select from operations.player_history_review where checked_at<now()-interval '9 days')
            or exists(select from public.fixture_detail_delivery_status d join public.fixtures f on f.id=d.fixture_id
                     where f.league_id=any(%s) and f.starting_at>=date_trunc('day',now())-interval '30 days'
                       and f.home_score is not null and f.away_score is not null
                       and not exists(select from public.fixture_stats_quality_exclusions x where x.fixture_id=f.id)
                       and d.status in ('verified','provider_sparse') and d.last_successful_at<now()-interval '18 hours')
        """, (leagues,))
        if cur.fetchone()[0]:
            return {"paused": "recent or protected work late"}
        rows, season, probes = choose(cur, leagues)
        control = []
        if probes and not rows:
            cur.execute("""select fixture_id from operations.history_rotation
                            where probe_at is null and league_id=any(%s) and season_id<>%s
                            order by checked_at desc nulls last limit 1""", (leagues, season))
            control = [r[0] for r in cur.fetchall()]
    if not rows and not control:
        return {}
    ids = [r[0] for r in rows] + probes + control
    data = fetch(ids)
    if not data:
        # One independent control, never per-ID fallback. Only treat a blank
        # batch as missing after the same endpoint returns known-good data.
        with db, db.cursor() as cur:
            cur.execute("""select f.id from public.fixtures f join public.fixture_detail_delivery_status d
                              on f.id=d.fixture_id where f.league_id=any(%s)
                              and d.last_successful_at>now()-interval '1 day'
                              and f.starting_at>now()-interval '30 days'
                              and d.status in ('verified','provider_sparse')
                              order by d.last_successful_at desc limit 1""", (leagues,))
            active = cur.fetchone()
        if not active or active[0] not in fetch([active[0]]):
            return {"paused": "empty batch"}
        control = [active[0]]
        data = {active[0]: True}
    if probes:
        with db, db.cursor() as cur:
            if any(f in data for f in probes):
                cur.execute("delete from operations.history_season_probe where season_id=%s", (season,))
            elif any(r[0] in data for r in rows) or any(f in data for f in control):
                cur.execute("""update operations.history_season_probe set misses=misses+1,
                                  next_at=now()+case when misses=1 then interval '7 days' else interval '30 days' end
                                where season_id=%s""", (season,))
    results = Counter()
    for row in rows:
        try:
            results[observe(db,row,data.get(row[0]))] += 1
        except Exception as exc:
            db.rollback()
            with db, db.cursor() as cur:
                cur.execute("select operations.player_history_key(%s),now()+interval '1 day'", (row[0],))
                version,due = cur.fetchone()
            results[save(db,row[0],row[2],version,None,"error",type(exc).__name__,due,{})] += 1
    # A newly inaccessible season needs independent misses on different days,
    # plus no recent success. Retry one season rather than every fixture.
    if results["missing"]:
        with db, db.cursor() as cur:
            cur.execute("""
              insert into operations.history_season_probe(season_id)
              select season_id from operations.history_rotation
              where season_id=any(%s) and probe_at is null
              group by season_id
              having count(*) filter(where outcome='missing' and observed_at>now()-interval '14 days')>=5
                 and min(observed_at) filter(where outcome='missing') < now()-interval '1 day'
                 and max(greatest(checked_at,last_successful_at)) < now()-interval '7 days'
              on conflict do nothing
            """, ([r[1] for r in rows],))
    return dict(results)


def fetch(ids):
    import requests
    from scripts.reconcile_stats_provider_queue import DETAIL_INCLUDE
    response = requests.get("https://api.sportmonks.com/v3/football/fixtures/multi/" + ",".join(map(str, ids)),
                            params={"include": DETAIL_INCLUDE}, timeout=(3, 8), allow_redirects=False,
                            headers={"Authorization": os.environ["SPORTMONKS_API_TOKEN"]})
    response.raise_for_status()
    items = response.json().get("data") or []
    if not isinstance(items,list) or any(r["id"] not in ids for r in items) or len(set(r["id"] for r in items)) != len(items):
        raise ValueError("invalid history batch")
    return {r["id"]:r for r in items}


if __name__ == "__main__":
    import psycopg2
    from scripts.postmatch_fixture_detail_delivery import parse_csv_ints
    start = time.monotonic()
    target = os.environ.get("SUPABASE_DB_URL_SESSION") or os.environ["SUPABASE_DB_URL"]
    db = psycopg2.connect(target, connect_timeout=4)
    try:
        result = run(db, parse_csv_ints(sys.argv[1]), fetch)
    except Exception as exc:
        db.rollback()
        result = {"error": type(exc).__name__}
    with db, db.cursor() as cur:
        cur.execute("""insert into operations.history_rotation_runs(elapsed_ms, result)
                       values (%s,%s::jsonb)""", (int((time.monotonic()-start)*1000), json.dumps(result)))
    print("history rotation", result, round(time.monotonic()-start,2))
    if "error" in result:
        sys.exit(1)
