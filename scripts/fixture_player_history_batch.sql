-- Run with psql -XAtq -v ON_ERROR_STOP=1 and explicit batch_after,
-- batch_size (1–64) and accepted_before (one fixed UTC audit cutoff).
-- Stream stdout to python -m scripts.audit_fixture_player_history off-host.
begin read only;
set local statement_timeout = '8s';
set local lock_timeout = '1s';

with fixtures_in_batch as materialized (
  select d.fixture_id, d.league_id, d.season_id, d.accepted_snapshot_id
  from public.fixture_detail_delivery_status d
  where d.fixture_id > :'batch_after'::bigint
    and d.accepted_snapshot_id is not null
    and exists (
      select 1 from public.fixture_detail_snapshots s
      where s.fixture_id = d.fixture_id and s.accepted_at <= :'accepted_before'::timestamptz
      offset 1 limit 1
    )
  order by d.fixture_id
  limit (case when :'batch_size'::integer between 1 and 64 then :'batch_size'::integer else -1 end)
)
select jsonb_build_object(
  'fixture_id', b.fixture_id, 'league_id', b.league_id, 'season_id', b.season_id,
  'accepted_snapshot_id_at_read', b.accepted_snapshot_id, 'observed_at', statement_timestamp(),
  'snapshots', coalesce((
    select jsonb_agg(jsonb_build_object('id',s.id,'lineups',(
      select jsonb_agg(jsonb_build_object(
        'id', l->'id', 'team_id', l->'team_id', 'player_id', l->'player_id', 'details', (
          select jsonb_agg(jsonb_build_object(
            'id', d->'id', 'type_id', d->'type_id',
            'type', jsonb_build_object('id',d#>'{type,id}'),
            'data',d->'data', 'value',d->'value'
          ))
          from jsonb_array_elements(case when jsonb_typeof(l->'details') = 'array'
            then l->'details' else '[]'::jsonb end) d
        )
      ))
      from jsonb_array_elements(case when jsonb_typeof(s.payload->'lineups') = 'array'
        then s.payload->'lineups' else '[]'::jsonb end) l
    ), 'accepted_at',s.accepted_at,'last_seen_at',s.last_seen_at) order by s.accepted_at,s.id)
    from public.fixture_detail_snapshots s
    where s.fixture_id = b.fixture_id and s.accepted_at <= :'accepted_before'::timestamptz
  ), '[]'),
  'serving', coalesce((
    select jsonb_agg(jsonb_build_object('team_id',s.team_id,'player_id',s.player_id,
      'type_id',s.type_id,'value',s.value,'snapshot_id',s.provider_snapshot_id))
    from public.fixture_player_statistics s where s.fixture_id = b.fixture_id
  ), '[]'),
  'appearances', coalesce((
    select jsonb_agg(jsonb_build_array(a.team_id,a.player_id))
    from public.fixture_players a where a.fixture_id = b.fixture_id
  ), '[]')
)::text
from fixtures_in_batch b order by b.fixture_id;

commit;
