-- The importer owns delivery dates. Comparison receipts have their own clock.
create table operations.history_rotation_runs (
  installed_at timestamptz primary key default clock_timestamp(),
  elapsed_ms integer, result jsonb
);
insert into operations.history_rotation_runs default values;
alter table operations.history_rotation_runs enable row level security;
revoke all on operations.history_rotation_runs from public,anon,authenticated,service_role;
create table operations.history_refresh (
  fixture_id bigint primary key,
  snapshot_id bigint not null,
  serving_key text not null,
  provider_key text,
  outcome text not null check(outcome in ('same','checking','confirmed','held','missing','incomplete','error')),
  reason text not null,
  failures int not null default 0,
  observed_at timestamptz not null default now(),
  checked_at timestamptz,
  first_checked_at timestamptz,
  next_at timestamptz not null,
  changes jsonb not null default '{}',
  check (outcome not in ('same','checking','confirmed','held') or checked_at is not null)
);
create table operations.history_season_probe (
  season_id bigint primary key,
  misses int not null default 1,
  next_at timestamptz not null default now()+interval '1 day'
);
-- Entire 2024 seasons absent from both season and multi-fixture reads on 29 Dec.
insert into operations.history_season_probe(season_id) values (22974),(23265),(22975),(23291),(22847);
alter table operations.history_refresh enable row level security;
alter table operations.history_season_probe enable row level security;
revoke all on operations.history_refresh,operations.history_season_probe from public,anon,authenticated,service_role;

-- An accepted import invalidates its predecessor's comparisons. Use the old
-- deadline for the first pass so the schedule change cannot erase a backlog.
create view operations.history_rotation as
select f.id fixture_id, f.league_id, f.season_id, d.accepted_snapshot_id snapshot_id,
       d.next_revalidation_at legacy_due, d.last_successful_at, f.starting_at,
       case when f.starting_at >= now()-interval '90 days' then 14 else 90 end cadence,
       coalesce(r.next_at,d.next_revalidation_at) due_at,
       r.outcome,r.first_checked_at,r.checked_at,r.observed_at,r.serving_key,r.provider_key,p.next_at probe_at
from public.fixture_detail_delivery_status d
join public.fixtures f on f.id=d.fixture_id
left join operations.history_refresh r on r.fixture_id=f.id and r.snapshot_id=d.accepted_snapshot_id
left join operations.history_season_probe p on p.season_id=f.season_id
where f.starting_at < date_trunc('day',now())-interval '30 days'
  and f.home_score is not null and f.away_score is not null
  and d.status in ('provider_sparse','verified') and d.provider_finished
  and d.reason_code='accepted' and d.accepted_snapshot_id is not null
  and d.player_stat_parity and d.lineup_parity and d.delivery_contract_version>=2
  and d.target_player_stat_count>0 and d.target_lineup_count>0
  and d.next_revalidation_at is not null and d.next_attempt_at is null
  and not exists(select from public.fixture_stats_quality_exclusions x where x.fixture_id=f.id)
  and not exists(select from operations.player_history_review h where h.fixture_id=f.id);
revoke all on operations.history_rotation from public,anon,authenticated,service_role;

create function operations.history_refresh_status() returns jsonb
language sql stable security definer set search_path='' as $$
 with scope as (
   select * from operations.history_rotation
   where league_id in (8,9,12,14,208,271,384,387,462,591,564,567,82,301,600,501,444,72,648,651,779,944,968,989)
 )
 select jsonb_build_object(
    'pending_import',(select count(*) from public.fixture_detail_delivery_status d join public.fixtures f on f.id=d.fixture_id where f.starting_at<date_trunc('day',now())-interval '30 days' and d.status='provider_pending' and d.accepted_snapshot_id is null and f.league_id in (8,9,12,14,208,271,384,387,462,591,564,567,82,301,600,501,444,72,648,651,779,944,968,989)),
    'total', count(*), 'unavailable', count(*) filter(where probe_at is not null),
    'seasons', count(distinct season_id) filter(where probe_at is not null),
    'first24',count(*) filter(where first_checked_at>now()-interval '1 day'),
    'checked', count(checked_at), 'same', count(*) filter(where outcome='same'),
    'checking',count(*) filter(where outcome='checking'),
    'confirmed',count(*) filter(where outcome='confirmed'),
    'held',count(*) filter(where outcome='held'),
    'retry',count(*) filter(where outcome in ('incomplete','missing','error')),
    'errors',count(*) filter(where outcome='error'),
    'due',count(*) filter(where probe_at is null and due_at<=now()),
    'legacy_due',count(*) filter(where legacy_due<=now()),
    'oldest14',min(greatest(checked_at,last_successful_at)) filter(where probe_at is null and cadence=14),
    'oldest90',min(greatest(checked_at,last_successful_at)) filter(where probe_at is null and cadence=90),
    'last_check',max(checked_at),
    'stalled',coalesce(max(checked_at),(select min(installed_at) from operations.history_rotation_runs))<now()-interval '6 hours'
              and count(*) filter(where probe_at is null and due_at<=now())>0
 ) from scope
$$;
revoke all on function operations.history_refresh_status() from public,anon,authenticated,service_role;
grant execute on function operations.history_refresh_status() to oddssearch_operations_health_writer;
