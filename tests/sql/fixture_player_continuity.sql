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
create table fixtures(id bigint primary key, home_team_id bigint, away_team_id bigint);
create table players(id bigint primary key, name text, display_name text, short_name text, common_name text,
  team_id bigint, team_updated_at timestamptz, image_path text);
create table fixture_detail_snapshots(id bigint primary key, fixture_id bigint, payload jsonb, accepted_at timestamptz);
create table fixture_detail_delivery_status(fixture_id bigint primary key, accepted_snapshot_id bigint);
create table fixture_players(fixture_id bigint, player_id bigint, team_id bigint, is_starter boolean,
  minutes_played integer, position_name text, detailed_position_id bigint, detailed_position_name text,
  detailed_position_code text, formation_field text, lineup_detailed_position_id bigint,
  lineup_detailed_position_name text, lineup_detailed_position_code text, formation_position integer,
  position_abbr text, provider_snapshot_id bigint, primary key(fixture_id,player_id));
create table fixture_statistics(fixture_id bigint, team_id bigint, type_id integer, value numeric, provider_snapshot_id bigint);
create table fixture_player_statistics(fixture_id bigint, player_id bigint, team_id bigint, type_id integer,
  value numeric, provider_snapshot_id bigint, primary key(fixture_id,player_id,type_id));

\ir ../../supabase/migrations/20260831191000_fixture_detail_atomic_publish_v2.sql

insert into teams values (11), (22);
insert into fixtures values (1,11,22), (2,11,22);
insert into players (id,name) values (37261890,'Dhari Al-Anazi'), (17,'A different player');
insert into fixture_detail_snapshots values
  (316771,1,'{"lineups":[{"id":14675652148,"team_id":11,"player_id":37261890,"details":[{"id":2435544713,"type_id":78,"team_id":11,"player_id":37261890}]}]}',now()),
  (317722,1,'{"lineups":[{"id":14675652148,"team_id":11,"player_id":null,"details":[{"id":2435544713,"type_id":78,"team_id":11,"player_id":null}]}]}',null),
  (318001,1,'{"lineups":[{"id":14675652148,"team_id":11,"player_id":17,"details":[{"id":2435544713,"type_id":78,"team_id":11,"player_id":17}]}]}',null),
  (318002,1,'{"lineups":[{"id":14675652148,"team_id":11,"player_id":37261890,"details":[{"id":2435544713,"type_id":78,"team_id":11,"player_id":37261890}]}]}',null),
  (318003,1,'{"lineups":[{"id":14675652148,"team_id":11,"player_id":37261890,"details":[]}]}',null),
  (318004,2,'{"lineups":[]}',null);
insert into fixture_detail_delivery_status values (1,316771);
select public.publish_fixture_detail_atomic_v2(1,316771,'[]','[{"player_id":37261890,"team_id":11}]','[]',
  '[{"player_id":37261890,"team_id":11,"type_id":78,"value":3}]');

\ir ../../supabase/migrations/20261218090155_fixture_player_continuity_guard.sql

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
  -- Ordinary parity/acceptance has no bearing on independent readback.
  update fixture_player_statistics set value = 4 where fixture_id=1;
  if not exists (select 1 from operations.fixture_player_continuity_evidence_v1
                where fixture_id=1 and missing_statistic and not missing_appearance) then
    raise exception 'Independent readback missed a changed serving value';
  end if;
  update fixture_player_statistics set value = 0 where fixture_id=1;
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
    or has_table_privilege('oddssearch_operations_check_runner','operations.fixture_player_continuity_reviews','INSERT')
    or not has_table_privilege('oddssearch_operations_check_runner','operations.fixture_player_continuity_evidence_v1','SELECT') then
    raise exception 'Continuity grants differ from contract';
  end if;
end
$test$;

set role oddssearch_operations_check_runner;
select count(*) from operations.fixture_player_continuity_evidence_v1;
reset role;

-- Rehearse restoring the exact predecessor while keeping all decision evidence.
\ir ../../supabase/rollbacks/fixture_player_continuity_guard.sql
select public.publish_fixture_detail_atomic_v2(1,318002,'[]','[{"player_id":37261890,"team_id":11}]','[]','[]');
