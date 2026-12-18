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
create schema operations;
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

-- Load the exact predecessor function from the verified release artifact.
\i :baseline
grant execute on function public.publish_fixture_detail_atomic_v2(bigint,bigint,jsonb,jsonb,jsonb,jsonb) to service_role;
revoke execute on function public.publish_fixture_detail_atomic_v2(bigint,bigint,jsonb,jsonb,jsonb,jsonb) from public;
insert into public.teams values (11), (22);
insert into public.fixtures values (1,11,22), (2,11,22), (3,11,22);
insert into public.players(id,name) values (37261890,'Verified starter'), (17,'Other player');
insert into public.fixture_detail_snapshots values
  (1,1,'{}',now()), (2,2,'{}',now()), (3,1,'{}',null);
insert into public.fixture_detail_delivery_status values (1,1);
select public.publish_fixture_detail_atomic_v2(1,1,'[]','[{"player_id":37261890,"team_id":11}]','[]',
  '[{"player_id":37261890,"team_id":11,"type_id":78,"value":3}]');
-- Reproduce the incident with an equal-size but incomplete history export.
begin;
select public.publish_fixture_detail_atomic_v2(1,null,'[]','[{"player_id":17,"team_id":11}]','[]',
  '[{"player_id":17,"team_id":11,"type_id":78,"value":2}]');
do $test$
begin
  if exists(select 1 from public.fixture_player_statistics where fixture_id=1 and player_id=37261890)
    or not exists(select 1 from public.fixture_player_statistics where fixture_id=1 and provider_snapshot_id is null)
    or (select accepted_snapshot_id from public.fixture_detail_delivery_status where fixture_id=1) <> 1 then
    raise exception 'Predecessor did not reproduce overwritten serving and stale accepted pointer';
  end if;
end
$test$;
rollback;

\ir ../../supabase/migrations/20261218205200_protect_accepted_fixture_detail.sql
\ir ../../supabase/migrations/20261218205200_protect_accepted_fixture_detail.sql

do $test$
declare
  result jsonb;
begin
  result := public.publish_fixture_detail_atomic_v2(1,null,'[]','[{"player_id":17,"team_id":11}]','[]',
    '[{"player_id":17,"team_id":11,"type_id":78,"value":2}]');
  if result->>'deferred' is distinct from 'verified_snapshot_required'
    or not exists(select 1 from public.fixture_player_statistics
      where fixture_id=1 and player_id=37261890 and value=3 and provider_snapshot_id=1)
    or exists(select 1 from public.fixture_players where fixture_id=1 and player_id=17) then
    raise exception 'Accepted serving facts changed: %', result;
  end if;
  if public.publish_fixture_detail_atomic_v2(2,null,'[]','[]','[]','[]')->>'deferred' is distinct from 'verified_snapshot_required' then
    raise exception 'Missing delivery pointer bypassed the accepted archive guard';
  end if;
  result := public.publish_fixture_detail_atomic_v2(3,null,'[]','[{"player_id":17,"team_id":11}]','[]','[]');
  if result ? 'deferred'
    or not exists(select 1 from public.fixture_players where fixture_id=3 and player_id=17) then
    raise exception 'Snapshotless first-time detail was incorrectly blocked';
  end if;
  result := public.publish_fixture_detail_atomic_v2(1,3,'[]','[{"player_id":37261890,"team_id":11}]','[]',
    '[{"player_id":37261890,"team_id":11,"type_id":78,"value":0}]');
  if result ? 'deferred'
    or not exists(select 1 from public.fixture_player_statistics where fixture_id=1 and value=0 and provider_snapshot_id=3) then
    raise exception 'Snapshot-aware explicit correction was incorrectly blocked';
  end if;
  if has_function_privilege('authenticated','public.publish_fixture_detail_atomic_v2(bigint,bigint,jsonb,jsonb,jsonb,jsonb)','execute')
    or not has_function_privilege('service_role','public.publish_fixture_detail_atomic_v2(bigint,bigint,jsonb,jsonb,jsonb,jsonb)','execute') then
    raise exception 'Publisher grants changed';
  end if;
end
$test$;

\ir ../../supabase/rollbacks/protect_accepted_fixture_detail.sql
\ir ../../supabase/rollbacks/protect_accepted_fixture_detail.sql
do $test$
begin
  if (select md5(prosrc) from pg_proc where oid='public.publish_fixture_detail_atomic_v2(bigint,bigint,jsonb,jsonb,jsonb,jsonb)'::regprocedure)
    <> 'a949594d1ba0637773e4a48bba808c2a' then
    raise exception 'Exact rollback did not restore the predecessor';
  end if;
end
$test$;
