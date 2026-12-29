"""One-time history refresh. Caller owns writer locks, timeouts and backups."""
from collections import Counter
from decimal import Decimal
import json
import time

FIELDS = {
    'fixture_players': 'player_id,team_id,is_starter,minutes_played,position_name,detailed_position_id,detailed_position_name,detailed_position_code,formation_field,formation_position,lineup_detailed_position_id,lineup_detailed_position_name,lineup_detailed_position_code,position_abbr',
    'fixture_statistics': 'team_id,type_id,value',
    'fixture_player_statistics': 'player_id,team_id,type_id,value',
}


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def facts(rows):
    return Counter(tuple(Decimal(str(v)) if isinstance(v, float) else v for v in row) for row in rows)


def compare(cur, fixture, staged, generation=None):
    for table, columns in FIELDS.items():
        cur.execute(f'select {columns},provider_snapshot_id from public.{table} where fixture_id=%s', (fixture,))
        rows = cur.fetchall()
        expected = facts([r[c] for c in columns.split(',')] for r in staged[table])
        require(rows and facts(r[:-1] for r in rows) == expected, table)
        if generation is not None:
            require(all(r[-1] == generation for r in rows), 'mixed generation')


def check_revision(worker, raw, accepted, scores, revision, observed):
    require(time.time() - observed >= 60 * worker.DEFAULT_STABLE_CONFIRMATION_MINUTES, 'confirmation too early')
    require(worker.normalized_provider_hash(raw) == revision, 'provider changed')
    keys = worker.provider_fixture_keys(raw, accepted)
    require(keys and accepted.keys <= keys, 'provider loss or identity')
    current = [(r['participant_id'], r['score']['goals']) for r in raw['scores'] if r['description'] == 'CURRENT']
    require(len(current) == 2 and dict(current) == scores, 'score')
    assessment = worker.assess_provider_payload(raw)
    require(assessment.finished and assessment.status in ('ready', 'provider_sparse'), 'incomplete')
    return assessment


class WithinTransaction:
    """Compose the installed workers without allowing an intermediate commit."""
    def __init__(self, connection):
        self.connection = connection

    def __getattr__(self, name):
        return getattr(self.connection, name)

    def commit(self):
        pass


def replace_source(conn, fixture, staged):
    for table, rows in staged.items():
        columns = list(rows[0])
        require(all(r['fixture_id'] == fixture for r in rows), 'other fixture')
        conn.execute(f'delete from {table} where fixture_id=?', (fixture,))
        conn.executemany(f"insert into {table} ({','.join(columns)}) values ({','.join('?' for _ in columns)})",
                         [[r[k] for k in columns] for r in rows])


def refresh(pg, local, raw, staged, pin, revision, observed, *, checks, resume=False):
    from scripts import postmatch_fixture_detail_delivery as worker, export_to_supabase as exporter
    target, source = WithinTransaction(pg), WithinTransaction(local)
    f = raw['id']
    cur = pg.cursor()
    exporter.lock_source_writes(cur)
    cur.execute("""select home_team_id,away_team_id,home_score,away_score,d.accepted_snapshot_id
        from public.fixtures f join public.fixture_detail_delivery_status d on d.fixture_id=f.id
        where f.id=%s and d.provider_finished and d.status in ('verified','provider_sparse')
        and not public.stats_fixture_is_excluded(f.id) for update of f,d nowait""", (f,))
    home, away, hg, ag, current = cur.fetchone()
    accepted = checks.accepted_fixture_keys(pg, f)
    require(accepted and accepted.snapshot_id == current, 'unaccepted')
    require((current != pin) == resume, 'snapshot changed')
    assessment = check_revision(checks, raw, accepted, {home: hg, away: ag}, revision, observed)
    compare(cur, f, staged)
    payload = worker.provider_payload_hash(raw)
    row = local.execute('select accepted_snapshot_id,attempts,status from fixture_detail_deliveries where fixture_id=?', (f,)).fetchone()
    require(row and row[0] == pin and row[2] in ('verified','provider_sparse'), 'source changed')
    if local.execute("select 1 from sqlite_master where name='fixture_accepted_key_rechecks'").fetchone():
        require(not local.execute('select 1 from fixture_accepted_key_rechecks where fixture_id=?', (f,)).fetchone(), 'recheck pending')
    replace_source(local, f, staged)
    before = worker.source_snapshot(local, f)
    require(worker.source_ready(before, assessment), 'incomplete source')
    if resume:
        cur.execute("""select 1 from public.fixture_detail_snapshots s
            join public.fixture_detail_delivery_status d on d.accepted_snapshot_id=s.id
            where s.id=%s and s.fixture_id=%s and s.payload_hash=%s and s.quality_status='accepted'
            and d.last_normalized_hash=%s""", (current, f, payload, revision))
        require(cur.fetchone(), 'unverified resume')
        generation = current
    else:
        generation = worker.persist_provider_snapshot('', f, raw['league_id'], raw['season_id'], raw,
                         assessment, payload, revision, target_conn=target)
        require(generation != pin, 'already current')
        result = exporter.atomic_fixture_detail_publish(target, fixture_id=f, snapshot_id=generation, **staged)
        require(result and not result.get('deferred'), 'deferred')
        worker.activate_provider_snapshot('', f, generation, target_conn=target)
    compare(cur, f, staged, generation)
    after = worker.target_snapshot(pg, f)
    require(not worker.compare_snapshots(before, after), 'parity')
    status = 'verified' if assessment.status == 'ready' else 'provider_sparse'
    local.execute("update fixture_detail_deliveries set last_attempted_at=? where fixture_id=?", (worker.iso(worker.utc_now()), f))
    worker.update_ledger(source, f, status, row[1]+1, assessment, source=before, target=after,
                         next_revalidation_at=worker.revalidation_time(raw['starting_at'], worker.utc_now()),
                         successful=True, payload_hash=payload, normalized_hash=revision,
                         accepted_snapshot_id=generation, stable_fetch_count=2)
    if not resume:
        worker.publish_delivery_status('', source, f, target_conn=target)
    cur.execute("""select accepted_snapshot_id,player_stat_parity,lineup_parity,last_normalized_hash
        from public.fixture_detail_delivery_status where fixture_id=%s""", (f,))
    require(cur.fetchone() == (generation, True, True, revision), 'delivery')
    return generation
