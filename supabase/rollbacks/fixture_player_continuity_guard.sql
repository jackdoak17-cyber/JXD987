begin;
set local lock_timeout = '5s';
set local statement_timeout = '20s';
select pg_advisory_xact_lock(hashtextextended('fixture_core_source_revision_v1', 0));
-- Coordinate with the existing source lock and move Operations back to its
-- prior reader before rollback. Keep receipts, reviews and incidents.
drop trigger fixture_players_continuity_insert on public.fixture_players;
drop trigger fixture_players_continuity_update on public.fixture_players;
drop trigger fixture_players_continuity_delete on public.fixture_players;
drop trigger fixture_player_stats_continuity_insert on public.fixture_player_statistics;
drop trigger fixture_player_stats_continuity_update on public.fixture_player_statistics;
drop trigger fixture_player_stats_continuity_delete on public.fixture_player_statistics;
-- Undo only still-current partial contributions. A newer whole accepted
-- revision or any independently changed physical row takes precedence.
with active as materialized (
  select r.*
  from operations.fixture_player_partial_count_receipts r
  join public.fixture_detail_delivery_status d
    on (d.fixture_id,d.accepted_snapshot_id)=(r.fixture_id,r.baseline_snapshot_id)
  where r.reversed_at is null
), bounds as materialized (
  select fixture_id,player_id,team_id,type_id,baseline_snapshot_id,
    min(candidate_snapshot_id) first_candidate,max(candidate_snapshot_id) last_candidate
  from active group by 1,2,3,4,5
), reverted as (
  update public.fixture_player_statistics s
    set value=old.previous_value,provider_snapshot_id=old.previous_snapshot_id,updated_at=old.previous_updated_at
  from bounds b
  join active old on (old.fixture_id,old.player_id,old.team_id,old.type_id,old.candidate_snapshot_id)=
    (b.fixture_id,b.player_id,b.team_id,b.type_id,b.first_candidate)
  join active current on (current.fixture_id,current.player_id,current.team_id,current.type_id,current.candidate_snapshot_id)=
    (b.fixture_id,b.player_id,b.team_id,b.type_id,b.last_candidate)
  where (s.fixture_id,s.player_id,s.team_id,s.type_id,s.provider_snapshot_id,s.value,s.updated_at)=
    (b.fixture_id,b.player_id,b.team_id,b.type_id,b.last_candidate,current.value,current.applied_at)
  returning b.fixture_id,b.player_id,b.team_id,b.type_id,b.baseline_snapshot_id
), journal as (
  update operations.fixture_player_partial_count_receipts r set reversed_at=clock_timestamp()
  from reverted v
  where (r.fixture_id,r.player_id,r.team_id,r.type_id,r.baseline_snapshot_id)=
    (v.fixture_id,v.player_id,v.team_id,v.type_id,v.baseline_snapshot_id) and r.reversed_at is null
  returning r.fixture_id,r.player_id
)
select public.refresh_player_stats_season_eligible(f.league_id::integer,f.season_id::integer,c.player_id,null)
from (select distinct fixture_id,player_id from journal) c join public.fixtures f on f.id=c.fixture_id;

drop function public.publish_fixture_detail_atomic_v2(bigint,bigint,jsonb,jsonb,jsonb,jsonb);
-- The forward migration creates this private writer. Remove the code on
-- rollback so an audited reactivation can reinstall it with the same ACL.
drop trigger historical_player_permit_must_be_consumed on operations.fixture_player_historical_write_permits;
drop function operations.require_consumed_historical_player_permit_v1();
drop function operations.prepare_historical_player_fact_v1(boolean,bigint,bigint,integer,bigint,numeric,bigint,timestamptz);
drop function operations.apply_fixture_player_proved_counts_v1(bigint,bigint,bigint,jsonb);
alter function operations.replace_fixture_detail_unchecked_v1(bigint,bigint,jsonb,jsonb,jsonb,jsonb)
  rename to publish_fixture_detail_atomic_v2;
alter function operations.publish_fixture_detail_atomic_v2(bigint,bigint,jsonb,jsonb,jsonb,jsonb)
  set schema public;
grant execute on function public.publish_fixture_detail_atomic_v2(bigint,bigint,jsonb,jsonb,jsonb,jsonb) to service_role;
commit;
