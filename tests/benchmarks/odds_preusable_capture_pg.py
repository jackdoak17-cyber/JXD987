import ast
import hashlib
import json
import os
import subprocess
import tempfile
from pathlib import Path

import psycopg2

"""Disposable PostgreSQL 17 replay of the deployed and candidate capture SQL.

Run directly; prints row digests, elapsed time and root-plan temporary I/O.
The deployed file was verified byte-for-byte against commit 0b66d3e.
"""

ROOT = Path(__file__).resolve().parents[2]
PG = Path(os.environ.get('ODDS_TEST_PG_BIN', '/opt/homebrew/opt/postgresql@17/bin'))
DEPLOYED_COMMIT = '0b66d3e732f63d7efae8e98ba0d2c6440ef00f9f'


def capture_sql(source):
    tree = ast.parse(source)
    for node in ast.walk(tree):
        if isinstance(node, ast.FunctionDef) and node.name == 'capture_pre_usable':
            for child in ast.walk(node):
                if isinstance(child, ast.Call) and isinstance(child.func, ast.Attribute) and child.func.attr == 'execute':
                    if child.args and isinstance(child.args[0], ast.Constant) and 'create temp table odds_pre_usable' in child.args[0].value:
                        return child.args[0].value
    raise RuntimeError('capture SQL missing')


with tempfile.TemporaryDirectory(prefix='odds-preusable-bench-') as directory:
    root = Path(directory)
    data = root / 'data'
    subprocess.run([str(PG / 'initdb'), '-D', str(data), '--auth-local=trust', '--no-instructions'], check=True, stdout=subprocess.DEVNULL)
    started = False
    try:
        subprocess.run([str(PG / 'pg_ctl'), '-D', str(data), '-l', str(root / 'postgres.log'), '-o', f"-c listen_addresses='' -k {root} -p 55461", 'start'], check=True, stdout=subprocess.DEVNULL)
        started = True
        with psycopg2.connect(host=str(root), port=55461, dbname='postgres') as connection:
            with connection.cursor() as cursor:
                cursor.execute('create table fixtures(id bigint primary key, starting_at timestamptz not null)')
                cursor.execute('create table odds_outcomes(id bigserial primary key, fixture_id bigint not null, bookmaker_id integer not null, market_key text not null, selection_key text not null, participant_type text, participant_id bigint, line numeric, price_decimal numeric not null, last_updated_at timestamptz)')
                cursor.execute('create table odds_quote_verifications(fixture_id bigint not null, bookmaker_id integer not null, market_key text not null, selection_key text not null, participant_type text not null, participant_id bigint not null, line_key numeric not null, price_decimal numeric not null, source_last_updated_at timestamptz, last_verified_at timestamptz not null, primary key(fixture_id,bookmaker_id,market_key,selection_key,participant_type,participant_id,line_key))')
                cursor.execute("insert into fixtures select g, now()+interval '7 days' from generate_series(1,2500) g")
                cursor.execute("insert into odds_outcomes(fixture_id,bookmaker_id,market_key,selection_key,participant_type,participant_id,line,price_decimal,last_updated_at) select (g % 2500)+1, 2, 'player_shots', 'over_'||g, 'player', g, 0.5, 2.0, now()-interval '10 minutes' from generate_series(1,150000) g")
                cursor.execute("insert into odds_quote_verifications select fixture_id,bookmaker_id,market_key,selection_key,participant_type,participant_id,coalesce(line,-9999),price_decimal,last_updated_at,now()-interval '10 minutes' from odds_outcomes where id<=1500")
                cursor.execute('analyze fixtures; analyze odds_outcomes; analyze odds_quote_verifications')
                cursor.execute("set work_mem='4MB'")
                old = subprocess.check_output(['git','show',f'{DEPLOYED_COMMIT}:scripts/odds_atomic_publication.py'], cwd=ROOT, text=True)
                new = (ROOT / 'scripts/odds_atomic_publication.py').read_text()
                for label, source in [('candidate',new),('deployed',old)]:
                    cursor.execute('explain (analyze,buffers,format json) '+capture_sql(source), (['player_shots'],['player_shots']))
                    plan = cursor.fetchone()[0][0]
                    cursor.execute('select * from odds_pre_usable order by fixture_id,selection_key')
                    rows = cursor.fetchall()
                    digest = hashlib.sha256(json.dumps(rows,default=str).encode()).hexdigest()
                    print(json.dumps({'variant':label,'rows':len(rows),'digest':digest,'execution_ms':plan['Execution Time'],'temp_read_blocks':plan['Plan'].get('Temp Read Blocks',0),'temp_written_blocks':plan['Plan'].get('Temp Written Blocks',0)}))
                    cursor.execute('drop table odds_pre_usable')
    finally:
        if started:
            subprocess.run([str(PG / 'pg_ctl'), '-D', str(data), '-m', 'immediate', 'stop'], check=True, stdout=subprocess.DEVNULL)
