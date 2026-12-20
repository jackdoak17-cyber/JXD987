\set ON_ERROR_STOP on
create role anon;
create role authenticated;
create role service_role;
create table public.fixture_delivery_releases (
  id uuid primary key, status text not null, created_at timestamptz not null default now(),
  published_at timestamptz, pin_expires_at timestamptz default now()+interval '1 hour',
  schedule_rows integer, metrics_rows integer, metadata jsonb
);
create table public.fixture_delivery_current_publication (release_id uuid references public.fixture_delivery_releases);
create table public.fixture_delivery_schedule (
  release_id uuid references public.fixture_delivery_releases, fixture_id bigint,
  starting_at timestamptz not null, home_team_id bigint, away_team_id bigint,
  primary key(release_id,fixture_id)
);
create table public.fixture_delivery_metrics (
  release_id uuid not null, fixture_id bigint not null, team_id bigint not null, side text not null,
  metrics_window int, metrics_mode text, season_scope text, source_max_starting_at timestamptz, metrics jsonb,
  foreign key(release_id,fixture_id) references public.fixture_delivery_schedule(release_id,fixture_id),
  primary key(release_id,fixture_id,team_id,side,metrics_window,metrics_mode,season_scope)
);
create table public.fixture_delivery_release_leases (release_id uuid, expires_at timestamptz, heartbeat_at timestamptz);
create function public.fixture_delivery_gc(timestamptz) returns int language sql as 'select 0';
grant select, insert, update, delete, truncate, references, trigger
  on fixture_delivery_releases,fixture_delivery_current_publication,fixture_delivery_schedule,fixture_delivery_metrics
  to service_role;
revoke all on function public.fixture_delivery_gc(timestamptz) from public;
grant execute on function public.fixture_delivery_gc(timestamptz) to service_role;

\ir ../../supabase/migrations/20261220184000_fixture_prematch_publication_fence.sql
\ir ../../supabase/migrations/20261220201000_fixture_delivery_lifecycle.sql
\ir ../../supabase/migrations/20261220201300_preserve_fixture_delivery_leases.sql

create function public.test_stage_fixture_release(uuid, int) returns void language sql as $$
  insert into public.fixture_delivery_releases(id,status) values ($1,'building');
  insert into public.fixture_delivery_schedule
    select $1,i,'2026-12-20 UTC',37,625 from generate_series(1,$2) i;
$$;

create function public.test_fill_fixture_metrics(uuid) returns void language sql as $$
  insert into public.fixture_delivery_metrics
    select $1,s.fixture_id,t.team,t.side,w,m,scope,'2026-12-19 UTC','{"sample":5,"avgPoints":1.4}'
      from public.fixture_delivery_schedule s
      cross join (values (37,'home'),(625,'away')) t(team,side)
      cross join generate_series(5,15) w
      cross join (values ('overall'),('venue')) modes(m)
      cross join (values ('all'),('current')) scopes(scope)
     where release_id=$1;
$$;

create function public.test_publish_fixture_release(uuid,int,int,text) returns void language sql as $$
  update public.fixture_delivery_releases
   set status='published',published_at=now(),schedule_rows=$2,metrics_rows=$3,
       metadata=jsonb_build_object(
        'semantic_projection_fingerprint',jsonb_build_object('algorithm_version',$4),
        'delivery_components','{"metrics":{"state":"ready"}}'::jsonb)
   where id=$1;
$$;

create function public.test_expect_cutoff_rejection(text) returns void language plpgsql as $$
begin
  execute $1;
  raise exception 'unsafe statement unexpectedly passed: %',$1;
exception when check_violation then null;
end
$$;

select public.test_stage_fixture_release('00000000-0000-0000-0000-000000000001',1);
select public.test_fill_fixture_metrics('00000000-0000-0000-0000-000000000001');
begin;
select public.test_publish_fixture_release('00000000-0000-0000-0000-000000000001',1,88,'fixture-delivery-v7-strict-prematch');
insert into public.fixture_delivery_current_publication values ('00000000-0000-0000-0000-000000000001');
commit;

select test_expect_cutoff_rejection($$update fixture_delivery_metrics set source_max_starting_at='2026-12-20 UTC'$$);
select test_expect_cutoff_rejection($$update fixture_delivery_schedule set starting_at='2026-12-18 UTC'$$);
select test_expect_cutoff_rejection($$delete from fixture_delivery_metrics$$);
select test_expect_cutoff_rejection($$delete from fixture_delivery_current_publication$$);
select test_expect_cutoff_rejection($$truncate fixture_delivery_metrics$$);
select test_expect_cutoff_rejection($$truncate fixture_delivery_releases cascade$$);
select test_expect_cutoff_rejection($$update fixture_delivery_releases set status='building'$$);
select test_expect_cutoff_rejection($$update fixture_delivery_releases set published_at=now()$$);
update fixture_delivery_releases set pin_expires_at=now()+interval '2 hours';

select public.test_stage_fixture_release('00000000-0000-0000-0000-000000000002',1);
select test_expect_cutoff_rejection($$update fixture_delivery_current_publication set release_id='00000000-0000-0000-0000-000000000002'$$);
select test_expect_cutoff_rejection($$select test_publish_fixture_release('00000000-0000-0000-0000-000000000002',1,0,'fixture-delivery-v7-strict-prematch')$$);
select public.test_fill_fixture_metrics('00000000-0000-0000-0000-000000000002');
select test_expect_cutoff_rejection($$select test_publish_fixture_release('00000000-0000-0000-0000-000000000002',1,88,'fixture-delivery-v6-provider-placeholder')$$);
select public.test_stage_fixture_release('00000000-0000-0000-0000-000000000003',1);
select test_expect_cutoff_rejection($$update fixture_delivery_metrics set release_id='00000000-0000-0000-0000-000000000003' where release_id='00000000-0000-0000-0000-000000000001' and side='home' and metrics_window=5 and metrics_mode='overall' and season_scope='all'$$);
begin;
select public.test_publish_fixture_release('00000000-0000-0000-0000-000000000002',1,88,'fixture-delivery-v7-strict-prematch');
update fixture_delivery_current_publication set release_id='00000000-0000-0000-0000-000000000002';
commit;

select test_expect_cutoff_rejection($$update fixture_delivery_current_publication set release_id='00000000-0000-0000-0000-000000000001'$$);
select test_expect_cutoff_rejection($$delete from fixture_delivery_metrics where release_id='00000000-0000-0000-0000-000000000001'$$);
select test_expect_cutoff_rejection($$update fixture_delivery_releases set pin_expires_at=now()+interval '3 hours' where id='00000000-0000-0000-0000-000000000001'$$);
begin;
-- The retained-release lease RPCs write one lease, then the exact pin,
-- within the same transaction. They cannot renew a quarantined pin.
insert into fixture_delivery_release_leases values ('00000000-0000-0000-0000-000000000001',now()+interval '4 hours',now());
update fixture_delivery_releases set pin_expires_at=now()+interval '4 hours' where id='00000000-0000-0000-0000-000000000001';
select test_expect_cutoff_rejection($$update fixture_delivery_releases set pin_expires_at=now()+interval '5 hours' where id='00000000-0000-0000-0000-000000000001'$$);
update fixture_delivery_releases set pin_expires_at=now()-interval '1 minute' where id='00000000-0000-0000-0000-000000000001';
select test_expect_cutoff_rejection($$update fixture_delivery_releases set pin_expires_at=now()+interval '4 hours' where id='00000000-0000-0000-0000-000000000001'$$);
rollback;
update fixture_delivery_releases set pin_expires_at=now()-interval '1 minute' where id='00000000-0000-0000-0000-000000000001';
insert into fixture_delivery_release_leases values ('00000000-0000-0000-0000-000000000001',now()+interval '1 hour',now());
select test_expect_cutoff_rejection($$delete from fixture_delivery_metrics where release_id='00000000-0000-0000-0000-000000000001'$$);
delete from fixture_delivery_release_leases;
delete from fixture_delivery_metrics where release_id='00000000-0000-0000-0000-000000000001';
delete from fixture_delivery_schedule where release_id='00000000-0000-0000-0000-000000000001';
delete from fixture_delivery_releases where id='00000000-0000-0000-0000-000000000001';

set role service_role;
select count(*) from fixture_delivery_metrics;
do $$
begin
  if has_table_privilege(current_user,'fixture_delivery_metrics','UPDATE')
     or has_table_privilege(current_user,'fixture_delivery_schedule','TRUNCATE')
     or has_table_privilege(current_user,'fixture_delivery_current_publication','INSERT')
     or has_function_privilege(current_user,'public.fixture_delivery_gc(timestamptz)','EXECUTE')
  then raise exception 'service role still has unused write permissions';
  end if;
  begin
    update fixture_delivery_metrics set source_max_starting_at=now();
    raise exception 'service role can still write';
  exception when insufficient_privilege then null;
  end;
end
$$;
reset role;
