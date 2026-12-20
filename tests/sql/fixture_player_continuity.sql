\set ON_ERROR_STOP on
-- Run on a freshly created disposable database only.
do $$
begin
  if current_database() !~ '^audit_fixture_continuity_' then
    raise exception 'Fixture continuity regression requires a disposable database';
  end if;
end
$$;

create role anon;
create role authenticated;
create role service_role;
create role oddssearch_operations_reader;
create role oddssearch_operations_check_runner;
create schema operations;
grant usage on schema operations to oddssearch_operations_reader, oddssearch_operations_check_runner;
create table teams(id bigint primary key);
create table fixtures(id bigint primary key, home_team_id bigint, away_team_id bigint, league_id integer default 8, season_id integer default 25583);
create table players(id bigint primary key, name text, display_name text, short_name text, common_name text,
  team_id bigint, team_updated_at timestamptz, image_path text);
create table fixture_detail_snapshots(id bigint primary key, fixture_id bigint, payload jsonb, accepted_at timestamptz, provider_status text not null default 'FT');
create table fixture_detail_delivery_status(fixture_id bigint primary key, accepted_snapshot_id bigint);
create table player_stats_metric_contract (
  metric_key text primary key, enabled boolean not null, zero_safe boolean not null, value_semantics text not null, source_type_ids integer[] not null
);
insert into player_stats_metric_contract values ('tackles',true,true,'count',array[78]), ('rating',true,false,'rating',array[118]);
create table fixture_players(fixture_id bigint, player_id bigint, team_id bigint, is_starter boolean,
  minutes_played integer, position_name text, detailed_position_id bigint, detailed_position_name text,
  detailed_position_code text, formation_field text, lineup_detailed_position_id bigint,
  lineup_detailed_position_name text, lineup_detailed_position_code text, formation_position integer,
  position_abbr text, provider_snapshot_id bigint, primary key(fixture_id,player_id));
create table fixture_statistics(fixture_id bigint, team_id bigint, type_id integer, value numeric, provider_snapshot_id bigint);
create table fixture_player_statistics(fixture_id bigint, player_id bigint, team_id bigint, type_id integer,
  value numeric, provider_snapshot_id bigint, updated_at timestamptz default now(), primary key(fixture_id,player_id,type_id));

create table fixture_quality_hold(fixture_id bigint primary key);
create table partial_profile_refresh(league_id int, season_id int, player_id bigint);
create function public.stats_fixture_is_excluded(p_fixture_id bigint) returns boolean
language sql as $$ select exists(select 1 from public.fixture_quality_hold where fixture_id=p_fixture_id) $$;
create function public.refresh_player_stats_season_eligible(p_league int,p_season int,p_player bigint,p_fixtures bigint[]) returns int
language sql as $$ insert into public.partial_profile_refresh values (p_league,p_season,p_player) returning 1 $$;

\ir ../../supabase/migrations/20260831191000_fixture_detail_atomic_publish_v2.sql

insert into teams values (11), (22);
insert into fixtures values (1,11,22), (2,11,22);
insert into players (id,name) values (37261890,'Dhari Al-Anazi'), (17,'A different player');
insert into fixture_detail_snapshots(id,fixture_id,payload,accepted_at) values
  (316771,1,'{"lineups":[{"id":14675652148,"team_id":11,"player_id":37261890,"details":[{"id":2435544713,"type_id":78,"team_id":11,"player_id":37261890}]}]}',now()),
  (317722,1,'{"lineups":[{"id":14675652148,"team_id":11,"player_id":null,"details":[{"id":2435544713,"type_id":78,"team_id":11,"player_id":null}]}]}',null),
  (318001,1,'{"lineups":[{"id":14675652148,"team_id":11,"player_id":17,"details":[{"id":2435544713,"type_id":78,"team_id":11,"player_id":17}]}]}',null),
  (318002,1,'{"lineups":[{"id":14675652148,"team_id":11,"player_id":37261890,"details":[{"id":2435544713,"type_id":78,"team_id":11,"player_id":37261890}]}]}',null),
  (318003,1,'{"lineups":[{"id":14675652148,"team_id":11,"player_id":37261890,"details":[]}]}',null),
  (318004,2,'{"lineups":[]}',null);
insert into fixture_detail_delivery_status values (1,316771);
select public.publish_fixture_detail_atomic_v2(1,316771,'[]','[{"player_id":37261890,"team_id":11}]','[]',
  '[{"player_id":37261890,"team_id":11,"type_id":78,"value":3}]');

\ir ../../supabase/migrations/20261218205200_protect_accepted_fixture_detail.sql

-- A missing-only historical repair uses the accepted snapshot and an existing
-- appearance. Complete it under the snapshotless guard before enabling the
-- continuity writer, which intentionally rejects raw writes for these facts.
insert into fixtures values (90,11,22);
insert into fixture_detail_snapshots(id,fixture_id,payload,accepted_at) values
  (90001,90,'{"lineups":[{"id":90,"team_id":11,"player_id":17,"details":[{"id":91,"type_id":78,"data":{"value":2}}]}]}',now());
select public.publish_fixture_detail_atomic_v2(90,90001,'[]','[{"player_id":17,"team_id":11,"minutes_played":90}]','[]','[]');
insert into fixture_detail_delivery_status values (90,90001);
insert into fixture_player_statistics(fixture_id,player_id,team_id,type_id,value,provider_snapshot_id)
  select a.fixture_id,a.player_id,a.team_id,78,2,d.accepted_snapshot_id
  from fixture_players a join fixture_detail_delivery_status d using(fixture_id)
  where (a.fixture_id,a.player_id,a.team_id,d.accepted_snapshot_id)=(90,17,11,90001)
    and not exists (select 1 from fixture_player_statistics s where (s.fixture_id,s.player_id,s.type_id)=(90,17,78));

\ir ../../supabase/migrations/20261218211700_fixture_player_continuity_guard.sql

-- Exercise the sealed worker's prepare, physical statement and row-count
-- contract together without giving the ordinary application any grants.
create function pg_temp.exercise_historical_fact(inv boolean,f bigint,p bigint,k integer,t bigint,v numeric,s bigint,u timestamptz)
returns void language plpgsql as $test_adapter$
begin
  perform operations.prepare_historical_player_fact_v1(inv,f,p,k,t,v,s,u);
  if inv then
    delete from public.fixture_player_statistics where
      (fixture_id,player_id,type_id,team_id,value,provider_snapshot_id,updated_at)=(f,p,k,t,v,s,u);
  else
    insert into public.fixture_player_statistics(fixture_id,player_id,type_id,team_id,value,provider_snapshot_id,updated_at)
      values (f,p,k,t,v,s,u);
  end if;
end
$test_adapter$;
-- Simulate the original stamped receipt captured before #253. Enroll it
-- while the initial continuity baseline is independently known to be absent.
begin;
create temporary table sealed_historical_receipts on commit drop as
  select fixture_id,player_id,type_id,team_id,value,provider_snapshot_id,updated_at
  from fixture_player_statistics where fixture_id=90;
\ir ../../scripts/sql/enroll_historical_player_repair_receipts.sql
savepoint test_preactivation_inverse;
select pg_temp.exercise_historical_fact(true,fixture_id,player_id,type_id,team_id,value,provider_snapshot_id,updated_at)
  from sealed_historical_receipts;
do $$ begin
  if exists(select 1 from fixture_player_statistics where fixture_id=90)
     or exists(select 1 from operations.fixture_player_continuity_receipts where fixture_id=90) then
    raise exception 'Preactivation receipt inverse did not restore the original absence';
  end if;
end $$;
rollback to savepoint test_preactivation_inverse;
commit;

do $historical_ordering$
begin
  if not exists (select 1 from fixture_player_statistics s
                 where (s.fixture_id,s.player_id,s.team_id,s.type_id,s.value,s.provider_snapshot_id)=(90,17,11,78,2,90001)) then
    raise exception 'Activating continuity did not preserve the completed historical fact';
  end if;
  begin
    insert into fixture_player_statistics(fixture_id,player_id,team_id,type_id,value,provider_snapshot_id)
      values (90,17,11,118,6,90001);
    raise exception 'Historical direct writer bypassed the active continuity guard';
  exception when check_violation then null;
  end;
end
$historical_ordering$;

do $test$
declare
  prior_appearance constant jsonb := '[{"player_id":37261890,"team_id":11}]';
  prior_stat constant jsonb := '[{"player_id":37261890,"team_id":11,"type_id":78,"value":3}]';
  zero_stat constant jsonb := '[{"player_id":37261890,"team_id":11,"type_id":78,"value":0}]';
  first_hold timestamptz;
  outcome jsonb;
begin
  -- Same aggregate, a different player. The old verified value stays visible.
  if public.publish_fixture_detail_atomic_v2(1,317722,'[]','[{"player_id":17,"team_id":11}]','[]',
      '[{"player_id":17,"team_id":11,"type_id":78,"value":3}]')->>'deferred' is distinct from 'player_fact_continuity'
    or (select value from fixture_player_statistics where player_id=37261890) is distinct from 3 then
    raise exception 'Equal-count null ID revision lost protected serving data';
  end if;
  if public.publish_fixture_detail_atomic_v2(1,null,'[]',prior_appearance,'[]',prior_stat)->>'deferred'
       is distinct from 'verified_snapshot_required' then
    raise exception 'Snapshotless refresh replaced accepted provenance';
  end if;
  if public.publish_fixture_detail_atomic_v2(1,null,'[]',prior_appearance,'[]',zero_stat)->>'deferred'
       is distinct from 'player_fact_continuity' then
    raise exception 'Snapshotless correction bypassed verified facts';
  end if;
  select first_seen_at into strict first_hold from operations.fixture_player_continuity_incidents where fixture_id=1;
  -- Even if normalized serving keys look identical, the raw association conflict matters.
  if public.publish_fixture_detail_atomic_v2(1,318001,'[]',prior_appearance,'[]',prior_stat)->>'deferred'
      is distinct from 'player_fact_continuity'
    or (select first_seen_at from operations.fixture_player_continuity_incidents where fixture_id=1) <> first_hold then
    raise exception 'Changed nonnull identities bypassed protection or reset the open incident';
  end if;
  -- A genuine correction to zero keeps the statistic key and clears the hold.
  outcome := public.publish_fixture_detail_atomic_v2(1,318002,'[]',prior_appearance,'[]',zero_stat);
  if outcome ? 'deferred'
    or (select value from fixture_player_statistics where player_id=37261890) is distinct from 0
    or exists (select 1 from operations.fixture_player_continuity_incidents where fixture_id=1 and resolved_at is null) then
    raise exception 'Legitimate zero or normal recovery blocked: %', outcome;
  end if;
  -- Model the alternate writers' actual statement shapes. Each failure
  -- must commit no partial replacement. An unverified pre-match row remains eligible.
  begin
    delete from fixture_players where fixture_id=1;
    raise exception 'P2 direct appearance delete bypassed the guard';
  exception when check_violation then null;
  end;
  begin
    insert into fixture_players(fixture_id,player_id,team_id) values(1,17,11)
      on conflict(fixture_id,player_id) do update set team_id=excluded.team_id;
    raise exception 'P2 direct appearance upsert bypassed the guard';
  exception when check_violation then null;
  end;
  begin
    delete from fixture_player_statistics where fixture_id=1;
    raise exception 'Scoped restore direct statistic delete bypassed the guard';
  exception when check_violation then null;
  end;
  begin
    update fixture_player_statistics set value=4 where fixture_id=1;
    raise exception 'Alternate statistic update bypassed the guard';
  exception when check_violation then null;
  end;
  insert into fixture_players(fixture_id,player_id,team_id) values(2,17,11);
  delete from fixture_players where fixture_id=2;

  -- Ordinary parity/acceptance has no bearing on independent readback.
  insert into operations.fixture_player_continuity_write_permits values (pg_current_xact_id(), 1);
  update fixture_player_statistics set value = 4 where fixture_id=1;
  if not exists (select 1 from operations.fixture_player_continuity_evidence_v1
                where fixture_id=1 and missing_statistic and not missing_appearance) then
    raise exception 'Independent readback missed a changed serving value';
  end if;
  update fixture_player_statistics set value = 0 where fixture_id=1;
  delete from operations.fixture_player_continuity_write_permits where fixture_id=1;
  if public.publish_fixture_detail_atomic_v2(1,318003,'[]',prior_appearance,'[]','[]')->>'deferred'
       is distinct from 'player_fact_continuity' then
    raise exception 'Missing statistic incorrectly treated as zero';
  end if;
  insert into operations.fixture_player_continuity_reviews
    (fixture_id,prior_snapshot_id,candidate_snapshot_id,gaps,evidence_reference)
    select fixture_id,prior_snapshot_id,candidate_snapshot_id,gaps,'isolated provider deletion evidence'
    from operations.fixture_player_continuity_incidents where fixture_id=1;
  outcome := public.publish_fixture_detail_atomic_v2(1,318003,'[]',prior_appearance,'[]','[]');
  if outcome ? 'deferred'
    or exists (select 1 from fixture_player_statistics where fixture_id=1) then
    raise exception 'Exact reviewed provider deletion did not take effect';
  end if;
  if public.publish_fixture_detail_atomic_v2(2,318004,'[]','[]','[]','[]') ? 'deferred' then
    raise exception 'First sparse fixture was blocked';
  end if;
  if has_function_privilege('anon','public.publish_fixture_detail_atomic_v2(bigint,bigint,jsonb,jsonb,jsonb,jsonb)','EXECUTE')
    or has_function_privilege('service_role','operations.replace_fixture_detail_unchecked_v1(bigint,bigint,jsonb,jsonb,jsonb,jsonb)','EXECUTE')
    or has_table_privilege('service_role','operations.fixture_player_continuity_write_permits','INSERT')
    or has_table_privilege('oddssearch_operations_check_runner','operations.fixture_player_continuity_reviews','INSERT')
    or not has_table_privilege('oddssearch_operations_check_runner','operations.fixture_player_continuity_evidence_v1','SELECT') then
    raise exception 'Continuity grants differ from contract';
  end if;
end
$test$;

-- Characterize the current behavior while the omitted-zero policy is reviewed.
insert into fixtures values (3,11,22), (4,11,22);
insert into fixture_detail_snapshots(id,fixture_id,payload,accepted_at) values
  (320001,3,'{"lineups":[]}',now()),
  (320002,3,'{"lineups":[]}',null),
  (320003,4,'{"lineups":[]}',now()),
  (320004,4,'{"lineups":[]}',null);
insert into fixture_detail_delivery_status values (4,320003);
do $review$
declare
  appearances constant jsonb := '[{"player_id":37261890,"team_id":11}]';
  outcome jsonb;
begin
  begin
    insert into fixture_players(fixture_id,player_id,team_id) values(3,17,11);
    raise exception 'Alternate writer bypassed retained accepted history without a delivery pointer';
  exception when check_violation then null;
  end;
  if public.publish_fixture_detail_atomic_v2(3,null,'[]','[]','[]','[]')->>'deferred'
     is distinct from 'verified_snapshot_required' then
    raise exception 'Snapshotless writer bypassed retained accepted history';
  end if;
  perform public.publish_fixture_detail_atomic_v2(3,320001,'[]',appearances,'[]',
    '[{"player_id":37261890,"team_id":11,"type_id":78,"value":3},
      {"player_id":37261890,"team_id":11,"type_id":80,"value":4}]');
  outcome := public.publish_fixture_detail_atomic_v2(3,320002,'[]',appearances,'[]',
    '[{"player_id":37261890,"team_id":11,"type_id":80,"value":0}]');
  if outcome->>'deferred' is distinct from 'player_fact_continuity'
    or (select value from fixture_player_statistics where fixture_id=3 and type_id=80) is distinct from 4 then
    raise exception 'Draft changed whole-revision handling for mixed changes';
  end if;
  -- An accepted pointer without surviving facts cannot establish old serving.
  outcome := public.publish_fixture_detail_atomic_v2(4,320004,'[]',appearances,'[]','[]');
  if outcome ? 'deferred'
    or exists (select 1 from fixture_player_statistics where fixture_id=4)
    or exists (select 1 from operations.fixture_player_continuity_evidence_v1
               where fixture_id=4 and missing_statistic) then
    raise exception 'Draft inferred a historical value or incident without evidence';
  end if;
end
$review$;

-- Ordinary covered omissions may represent an already verified zero.
-- Similar omissions cannot erase a verified positive or an undefined rate.
insert into fixtures values (5,11,22), (6,11,22), (7,11,22), (8,11,22);
insert into fixture_detail_snapshots(id,fixture_id,payload,accepted_at,provider_status) values
  (51,5,'{}',now(),'FT'), (52,5,'{}',null,'FT'),
  (61,6,'{}',now(),'FT'), (62,6,'{}',null,'FT'),
  (71,7,'{}',now(),'FT'), (72,7,'{}',null,'LIVE'),
  (81,8,'{}',now(),'FT'), (82,8,'{}',null,'FT');
do $zero$
declare
  appearances constant jsonb := '[{"player_id":37261890,"team_id":11,"minutes_played":71},
                                   {"player_id":17,"team_id":11,"minutes_played":40}]';
  witness constant jsonb := '[{"player_id":17,"team_id":11,"type_id":78,"value":2}]';
  prior_zero constant jsonb := '[{"player_id":37261890,"team_id":11,"type_id":78,"value":0}]';
  prior_positive constant jsonb := '[{"player_id":37261890,"team_id":11,"type_id":78,"value":3}]';
begin
  perform public.publish_fixture_detail_atomic_v2(5,51,'[]',appearances,'[]',prior_zero || witness);
  perform public.publish_fixture_detail_atomic_v2(6,61,'[]',appearances,'[]',prior_positive || witness);
  perform public.publish_fixture_detail_atomic_v2(7,71,'[]',appearances,'[]',prior_zero || witness);
  perform public.publish_fixture_detail_atomic_v2(8,81,'[]',appearances,'[]',prior_zero || witness);
  if public.publish_fixture_detail_atomic_v2(5,52,'[]',appearances,'[]',witness) ? 'deferred' then
    raise exception 'Ordinary covered omitted zero was held';
  end if;
  if public.publish_fixture_detail_atomic_v2(6,62,'[]',appearances,'[]',witness)->>'deferred'
       is distinct from 'player_fact_continuity' then
    raise exception 'An unexplained positive-to-omitted revision was accepted';
  end if;
  if public.publish_fixture_detail_atomic_v2(7,72,'[]',appearances,'[]',witness)->>'deferred'
       is distinct from 'player_fact_continuity' then
    raise exception 'An in-play omission established a final zero';
  end if;
  if public.publish_fixture_detail_atomic_v2(8,82,'[]',appearances,'[]','[]')->>'deferred'
       is distinct from 'player_fact_continuity' then
    raise exception 'An uncovered omission falsely established a zero';
  end if;
end
$zero$;

-- Prove the exact scope of unrelated verified corrections while the
-- raw snapshot is still pending. Agreement needs both player/team identity
-- and the provider statistic identity, plus raw-to-normalised numeric parity.
insert into fixtures values (9,11,22);
insert into public.fixture_detail_snapshots (id,fixture_id,payload,accepted_at) values
  (91,9,'{"lineups":[
    {"id":101,"team_id":11,"player_id":37261890,"details":[{"id":8001,"team_id":11,"player_id":37261890,"type_id":78,"data":{"value":3}}]},
    {"id":102,"team_id":11,"player_id":17,"details":[{"id":8002,"team_id":11,"player_id":17,"type_id":78,"data":{"value":2}}]}]}',now()),
  (92,9,'{"lineups":[
    {"id":101,"team_id":11,"player_id":null,"details":[{"id":8001,"team_id":11,"player_id":null,"type_id":78,"data":{"value":3}}]},
    {"id":102,"team_id":11,"player_id":17,"details":[{"id":8002,"team_id":11,"player_id":17,"type_id":78,"data":{"value":0}}]}]}',null),
  (93,9,'{"lineups":[
    {"id":101,"team_id":11,"player_id":null,"details":[{"id":8001,"team_id":11,"player_id":null,"type_id":78,"data":{"value":3}}]},
    {"id":102,"team_id":11,"player_id":17,"details":[{"id":8002,"team_id":11,"player_id":17,"type_id":78,"data":{"value":4}},
        {"id":8002,"team_id":11,"player_id":17,"type_id":78,"data":{"value":4}}]}]}',null);
do $mixed$
declare
  remaining_player constant jsonb := '[{"player_id":17,"team_id":11,"minutes_played":40}]';
  outcome jsonb;
  correction jsonb;
  written integer;
  replayed integer;
begin
  perform public.publish_fixture_detail_atomic_v2(9,91,'[]',
    remaining_player || '[{"player_id":37261890,"team_id":11,"minutes_played":71}]','[]',
    '[{"player_id":37261890,"team_id":11,"type_id":78,"value":3},{"player_id":17,"team_id":11,"type_id":78,"value":2}]');
  outcome := public.publish_fixture_detail_atomic_v2(9,92,'[]',remaining_player,'[]',
    '[{"player_id":17,"team_id":11,"type_id":78,"value":0}]');
  select independent_count_corrections into strict correction
    from operations.fixture_player_continuity_incidents where fixture_id=9;
  if outcome->>'deferred' is distinct from 'player_fact_continuity'
    or correction is distinct from '[{"player_id":17,"team_id":11,"type_id":78,"prior_value":2,"value":0,"stat_id":"8002","lineup_id":"102"}]'::jsonb
    or (select value from fixture_player_statistics where fixture_id=9 and player_id=37261890) is distinct from 3
    or (select independent_correction_count from operations.fixture_player_continuity_evidence_v1 where fixture_id=9) is distinct from 1 then
    raise exception 'The mixed revision must retain missing identity and expose only the proved correction: %', correction;
  end if;
  if operations.apply_fixture_player_proved_counts_v1(9,91,93,correction) is distinct from 0 then
    raise exception 'A private projection reused proof from a different candidate';
  end if;
  begin
    written := operations.apply_fixture_player_proved_counts_v1(9,91,92,correction);
    replayed := operations.apply_fixture_player_proved_counts_v1(9,91,92,correction);
    if written is distinct from 1
      or (select value from fixture_player_statistics where fixture_id=9 and player_id=17) is distinct from 0
      or (select provider_snapshot_id from fixture_player_statistics where fixture_id=9 and player_id=17) is distinct from 92
      or (select value from fixture_player_statistics where fixture_id=9 and player_id=37261890) is distinct from 3
      or (select snapshot_id from operations.fixture_player_continuity_receipts where fixture_id=9) is distinct from 91
      or (select previous_value from operations.fixture_player_partial_count_receipts where fixture_id=9) is distinct from 2
      or replayed is distinct from 0 then
      raise exception 'Partial count writer changed an unproved fact, lost provenance or replayed its receipt (writes: %, replay: %)', written, replayed;
    end if;
    if (select missing_statistic from operations.fixture_player_continuity_evidence_v1 where fixture_id=9)
        is distinct from false
      or not exists (select 1 from operations.fixture_player_continuity_unresolved_keys_v1
        where fixture_id=9 and player_id=37261890 and type_id is null)
      or exists (select 1 from operations.fixture_player_continuity_unresolved_keys_v1
        where fixture_id=9 and player_id=17) then
      raise exception 'Independent exact evidence or per-fact dispute scope did not match';
    end if;
    insert into operations.fixture_player_continuity_write_permits values (pg_current_xact_id(),9);
    update fixture_player_statistics set value=1 where fixture_id=9 and player_id=17 and type_id=78;
    delete from operations.fixture_player_continuity_write_permits where fixture_id=9;
    if (select missing_statistic from operations.fixture_player_continuity_evidence_v1 where fixture_id=9)
        is distinct from true then
      raise exception 'A conflicting effective value was hidden by the partial receipt';
    end if;
    raise sqlstate 'P0900' using message = 'Rollback isolated partial projection';
  exception when sqlstate 'P0900' then
    null;
  end;
  if (select value from fixture_player_statistics where fixture_id=9 and player_id=17) is distinct from 2
    or exists (select 1 from operations.fixture_player_partial_count_receipts where fixture_id=9) then
    raise exception 'Partial count transaction did not restore serving and receipts on rollback';
  end if;
  perform public.publish_fixture_detail_atomic_v2(9,92,'[]',remaining_player,'[]',
    '[{"player_id":17,"team_id":11,"type_id":78,"value":1}]');
  if (select independent_count_corrections from operations.fixture_player_continuity_incidents where fixture_id=9) <> '[]'::jsonb then
    raise exception 'A normalisation discrepancy falsely qualified as a verified correction';
  end if;
  perform public.publish_fixture_detail_atomic_v2(9,93,'[]',remaining_player,'[]',
    '[{"player_id":17,"team_id":11,"type_id":78,"value":4}]');
  if (select independent_count_corrections from operations.fixture_player_continuity_incidents where fixture_id=9) <> '[]'::jsonb then
    raise exception 'Duplicate provider records falsely qualified as verified corrections';
  end if;
end
$mixed$;

-- The normal atomic entry point publishes only proved independent counts
-- after an exact accepted baseline exists. A quarantine still blocks writes.
do $mixed_writer$
declare
  appearance constant jsonb := '[{"player_id":17,"team_id":11,"minutes_played":40}]';
  correction constant jsonb := '[{"player_id":17,"team_id":11,"type_id":78,"value":0}]';
  outcome jsonb;
begin
  insert into fixture_detail_delivery_status values (9,91);
  insert into fixture_quality_hold values (9);
  outcome := public.publish_fixture_detail_atomic_v2(9,92,'[]',appearance,'[]',correction);
  if outcome->>'independent_count_corrections_applied' is distinct from '0'
    or (select value from fixture_player_statistics where fixture_id=9 and player_id=17) is distinct from 2 then
    raise exception 'Protected fixture allowed a write while quarantined';
  end if;
  delete from fixture_quality_hold where fixture_id=9;
  begin
    outcome := public.publish_fixture_detail_atomic_v2(9,92,'[]',appearance,'[]',correction);
    if outcome->>'independent_count_corrections_applied' is distinct from '1' then
      raise exception 'Expected an independent correction in the rollback rehearsal';
    end if;
    raise sqlstate 'P0900' using message = 'Abort mixed publication';
  exception when sqlstate 'P0900' then
    null;
  end;
  if exists (select 1 from operations.fixture_player_partial_count_receipts where fixture_id=9)
    or exists (select 1 from partial_profile_refresh)
    or (select value from fixture_player_statistics where fixture_id=9 and player_id=17) is distinct from 2 then
    raise exception 'Mixed publication did not roll back its fact, projection and receipt together';
  end if;
  outcome := public.publish_fixture_detail_atomic_v2(9,92,'[]',appearance,'[]',correction);
  if outcome->>'deferred' is distinct from 'player_fact_continuity'
    or outcome->>'independent_count_corrections_applied' is distinct from '1'
    or (select value from fixture_player_statistics where fixture_id=9 and player_id=17) is distinct from 0
    or (select value from fixture_player_statistics where fixture_id=9 and player_id=37261890) is distinct from 3
    or (select accepted_snapshot_id from fixture_detail_delivery_status where fixture_id=9) is distinct from 91
    or (select count(*) from partial_profile_refresh where (league_id,season_id,player_id)=(8,25583,17)) <> 1
    or exists (select 1 from partial_profile_refresh where player_id<>17)
    or not exists (select 1 from operations.fixture_player_continuity_unresolved_keys_v1 where fixture_id=9 and player_id=37261890) then
    raise exception 'Atomic mixed publication changed unresolved data or missed its narrow profile refresh';
  end if;
  if public.publish_fixture_detail_atomic_v2(9,92,'[]',appearance,'[]',correction)->>'independent_count_corrections_applied'
       is distinct from '0'
    or public.publish_fixture_detail_atomic_v2(9,91,'[]','[]','[]','[]')->>'deferred'
       is distinct from 'stale_provider_revision'
    or (select count(*) from partial_profile_refresh) <> 1 then
    raise exception 'Replay repeated the refresh or an older snapshot was admitted after partial publication';
  end if;
end
$mixed_writer$;

-- A stale refresh fails closed both before the first continuity receipt
-- and after a newer snapshot receipt exists. A previously accepted payload is
-- still stale even when its identity and row totals match the current fixture.
insert into fixtures values (10,11,22);
insert into public.fixture_detail_snapshots (id,fixture_id,payload,accepted_at) values
  (1001,10,'{"lineups":[]}',now()), (1002,10,'{"lineups":[]}',now());
insert into fixture_detail_delivery_status values (10,1002);
do $stale$
declare
  appearance constant jsonb := '[{"player_id":17,"team_id":11,"minutes_played":40}]';
  older constant jsonb := '[{"player_id":17,"team_id":11,"type_id":78,"value":1}]';
  newer constant jsonb := '[{"player_id":17,"team_id":11,"type_id":78,"value":4}]';
begin
  if public.publish_fixture_detail_atomic_v2(10,1001,'[]',appearance,'[]',older)->>'deferred'
      is distinct from 'stale_provider_revision'
    or exists (select 1 from fixture_player_statistics where fixture_id=10) then
    raise exception 'Older provider revision was published before receipt creation';
  end if;
  perform public.publish_fixture_detail_atomic_v2(10,1002,'[]',appearance,'[]',newer);
  if public.publish_fixture_detail_atomic_v2(10,1001,'[]',appearance,'[]',older)->>'deferred'
      is distinct from 'stale_provider_revision'
    or (select value from fixture_player_statistics where fixture_id=10) is distinct from 4
    or (select snapshot_id from operations.fixture_player_continuity_receipts where fixture_id=10)
      is distinct from 1002
    or exists (select 1 from operations.fixture_player_continuity_incidents where fixture_id=10) then
    raise exception 'Older provider revision overwrote serving or opened a false incident';
  end if;
end
$stale$;

set role oddssearch_operations_check_runner;
select count(*) from operations.fixture_player_continuity_evidence_v1;
reset role;

-- An independent newer correction after a partial receipt must survive rollback.
insert into fixtures values (11,11,22);
insert into fixture_detail_delivery_status values (11,110);
begin;
insert into operations.fixture_player_continuity_write_permits values (pg_current_xact_id(),11);
-- The earlier receipt refers to value 3 at source 111. Value 5/source 112 is current.
insert into fixture_player_statistics(fixture_id,player_id,team_id,type_id,value,provider_snapshot_id)
values (11,17,11,78,5,112);
insert into operations.fixture_player_partial_count_receipts
  (fixture_id,player_id,team_id,type_id,baseline_snapshot_id,candidate_snapshot_id,
   previous_snapshot_id,previous_updated_at,previous_value,value,provider_stat_id,provider_lineup_id,applied_at)
values (11,17,11,78,110,111,110,now()-interval '1 hour',2,3,'10','20',now()-interval '30 minutes');
delete from operations.fixture_player_continuity_write_permits where fixture_id=11;
commit;

-- Rehearse restoring the exact predecessor while keeping all decision evidence.
\ir ../../supabase/rollbacks/fixture_player_continuity_guard.sql
select public.publish_fixture_detail_atomic_v2(1,318002,'[]','[{"player_id":37261890,"team_id":11}]','[]','[]');

do $inverse$
begin
  if (select value from public.fixture_player_statistics where fixture_id=9 and player_id=17) is distinct from 2
    or (select provider_snapshot_id from public.fixture_player_statistics where fixture_id=9 and player_id=17) is distinct from 91
    or not exists (select 1 from operations.fixture_player_partial_count_receipts where fixture_id=9 and reversed_at is not null)
    or (select count(*) from partial_profile_refresh where player_id=17) <> 2
    or (select value from public.fixture_player_statistics where fixture_id=11 and player_id=17) is distinct from 5
    or (select provider_snapshot_id from public.fixture_player_statistics where fixture_id=11 and player_id=17) is distinct from 112
    or exists (select 1 from operations.fixture_player_partial_count_receipts where fixture_id=11 and reversed_at is not null) then
    raise exception 'Release inverse failed to restore a current partial contribution and publish its restored aggregate';
  end if;
end
$inverse$;

-- The release may be reactivated after a guarded rollback. Previously
-- restored facts must still participate in the next continuity comparison.
\ir ../../supabase/migrations/20261218211700_fixture_player_continuity_guard.sql
do $reactivated$
declare
  decision jsonb;
begin
  decision := public.publish_fixture_detail_atomic_v2(90,90001,'[]',
    '[{"player_id":17,"team_id":11,"minutes_played":90}]','[]','[]');
  if decision->>'deferred' is null or not exists (
    select 1 from fixture_player_statistics
    where (fixture_id,player_id,team_id,type_id,value,provider_snapshot_id)=(90,17,11,78,2,90001)
  ) or not exists (
    select 1 from operations.fixture_player_partial_count_receipts
    where fixture_id=9 and reversed_at is not null
  ) then
    raise exception 'Reactivation lost the restored fact or its retained decision evidence';
  end if;
end
$reactivated$;

-- Same accepted fixture as the earlier ordering test. Deliberately give it
-- an accepted continuity receipt with an omitted serving key.
insert into fixtures values (91,11,22);
insert into fixture_detail_snapshots(id,fixture_id,payload,accepted_at)
  select 91001,91,payload,now() from fixture_detail_snapshots where id=90001;
insert into fixture_detail_delivery_status values (91,91001);
select public.publish_fixture_detail_atomic_v2(91,91001,'[]',
  '[{"player_id":17,"team_id":11,"minutes_played":90}]','[]','[]');

do $compatibility$
declare
  stamp timestamptz := clock_timestamp();
  decision jsonb;
  prior jsonb;
begin
  if has_function_privilege('service_role',
    'operations.prepare_historical_player_fact_v1(boolean,bigint,bigint,integer,bigint,numeric,bigint,timestamptz)','execute')
    or has_table_privilege('authenticated','operations.fixture_player_historical_write_permits','insert') then
    raise exception 'Historical repair is accessible to a routine role';
  end if;
  select to_jsonb(r) into strict prior from operations.fixture_player_continuity_receipts r where fixture_id=91;
  begin
    perform operations.prepare_historical_player_fact_v1(false,91,17,78,11,2,91001,stamp);
    set constraints all immediate;
    raise exception 'A prepared fact could commit without a physical write';
  exception when raise_exception then
    if sqlerrm <> 'Historical player permit was not consumed by its exact fact' then raise; end if;
  end;
  begin
    perform operations.prepare_historical_player_fact_v1(false,91,17,78,11,2,91001,stamp);
    insert into fixture_player_statistics(fixture_id,player_id,type_id,team_id,value,provider_snapshot_id,updated_at)
    values (91,17,78,11,2,91001,stamp),(91,17,118,11,9,91001,stamp);
    raise exception 'A second unproved statistic used the approved permit';
  exception when check_violation then null; end;
  begin
    perform pg_temp.exercise_historical_fact(false,91,17,78,11,99,91001,stamp);
    raise exception 'Unproved historical value accepted';
  exception when raise_exception then
    if sqlerrm <> 'Accepted provider scalar does not corroborate historical fact' then raise; end if;
  end;
  perform pg_temp.exercise_historical_fact(false,91,17,78,11,2,91001,stamp);
  begin
    delete from fixture_player_statistics where fixture_id=91;
    raise exception 'Previous repair authorized another writer';
  exception when check_violation then null; end;
  begin
    perform pg_temp.exercise_historical_fact(true,91,17,78,11,2,91001,stamp+interval '1 second');
    raise exception 'Inverse accepted a different timestamp';
  exception when no_data_found then null; end;
  perform pg_temp.exercise_historical_fact(true,91,17,78,11,2,91001,stamp);
  if prior is distinct from (select to_jsonb(r) from operations.fixture_player_continuity_receipts r where fixture_id=91)
    or exists(select 1 from fixture_player_statistics where fixture_id=91) then
    raise exception 'Receipt or serving row differs after inverse';
  end if;
  perform pg_temp.exercise_historical_fact(false,91,17,78,11,2,91001,stamp);
  decision := public.publish_fixture_detail_atomic_v2(91,91001,'[]',
    '[{"player_id":17,"team_id":11,"minutes_played":90}]','[]','[]');
  if decision->>'deferred' is null or not exists(select 1 from fixture_player_statistics where fixture_id=91 and value=2)
    or exists(select 1 from operations.fixture_player_historical_write_permits) then
    raise exception 'Later omission lost the repaired fact or left authorization active';
  end if;
end
$compatibility$;
