-- Release transaction only, immediately after installing continuity and before
-- releasing the source writer fence. The operator loads the verified, sealed
-- preactivation seven-column receipts into pg_temp.sealed_historical_receipts.
-- A later publication or prior continuity decision requires reconciliation.
do $enroll$
declare
  wanted bigint;
  enrolled bigint;
begin
  if not pg_try_advisory_xact_lock(hashtextextended('fixture_core_source_revision_v1',0)) then
    raise exception 'Ordinary source writer has priority';
  end if;
  select count(*) into wanted from pg_temp.sealed_historical_receipts;
  if wanted=0 then raise exception 'Empty sealed historical receipt inventory'; end if;
  insert into operations.fixture_player_historical_repairs
      (fixture_id,player_id,type_id,team_id,value,provider_snapshot_id,updated_at,baseline_at,added_baseline_key)
    select q.fixture_id,q.player_id,q.type_id,q.team_id,q.value,q.provider_snapshot_id,q.updated_at,null,false
    from pg_temp.sealed_historical_receipts q
    join public.fixture_player_statistics st using(fixture_id,player_id,type_id,team_id,value,provider_snapshot_id,updated_at)
    join public.fixture_detail_delivery_status d on (d.fixture_id,d.accepted_snapshot_id)=(q.fixture_id,q.provider_snapshot_id)
    join public.fixture_detail_snapshots s on (s.id,s.fixture_id)=(q.provider_snapshot_id,q.fixture_id) and s.accepted_at is not null
    join public.fixture_players a on (a.fixture_id,a.player_id,a.team_id)=(q.fixture_id,q.player_id,q.team_id) and a.minutes_played>0
    where not public.stats_fixture_is_excluded(q.fixture_id)
      and not exists(select 1 from operations.fixture_player_continuity_receipts r where r.fixture_id=q.fixture_id)
      and not exists(select 1 from operations.fixture_player_continuity_incidents i where i.fixture_id=q.fixture_id and i.resolved_at is null)
      and not exists(select 1 from operations.fixture_player_partial_count_receipts p where p.fixture_id=q.fixture_id and p.reversed_at is null);
  get diagnostics enrolled=row_count;
  if enrolled<>wanted then raise exception 'Legacy inventory changed: checked % of %',enrolled,wanted; end if;
end
$enroll$;
