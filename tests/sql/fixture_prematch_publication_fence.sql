\set ON_ERROR_STOP on
create role anon;
create role authenticated;
create role service_role;
create table public.fixture_delivery_releases (id uuid primary key, status text not null);
create table public.fixture_delivery_schedule (
  release_id uuid not null, fixture_id bigint not null, starting_at timestamptz not null,
  primary key (release_id, fixture_id)
);
create table public.fixture_delivery_metrics (
  release_id uuid not null, fixture_id bigint not null, source_max_starting_at timestamptz, metrics jsonb not null
);
create table public.fixture_delivery_current_publication (release_id uuid not null);
\ir ../../supabase/migrations/20261220184000_fixture_prematch_publication_fence.sql
do $test$
declare
  good constant uuid := '7cc37738-a46b-4b2e-867b-a408afb8763a';
  bad constant uuid := '5b6f7056-4249-4273-978c-6e809264f57e';
  kickoff constant timestamptz := '2026-12-19 19:45 UTC';
  cutoff timestamptz;
begin
  insert into public.fixture_delivery_releases values (good,'building'),(bad,'building');
  insert into public.fixture_delivery_schedule values (good,19713461,kickoff),(bad,19713461,kickoff);
  insert into public.fixture_delivery_metrics values (good,19713461,'2026-12-14 19:45 UTC','{"sample":5}'),(good,19713461,null,'{"sample":0}');
  update public.fixture_delivery_releases set status='published' where id=good;
  insert into public.fixture_delivery_current_publication values (good);
  foreach cutoff in array array[kickoff,kickoff+interval '1 second',null] loop
    insert into public.fixture_delivery_metrics values (bad,19713461,cutoff,'{"sample":5}');
    begin
      update public.fixture_delivery_releases set status='published' where id=bad;
      update public.fixture_delivery_current_publication set release_id=bad;
      raise exception 'invalid release escaped';
    exception when check_violation then null;
    end;
    delete from public.fixture_delivery_metrics where release_id=bad;
  end loop;
  insert into public.fixture_delivery_metrics values (bad,19713462,null,'{"sample":0}');
  begin
    update public.fixture_delivery_releases set status='published' where id=bad;
    raise exception 'unbound metric escaped';
  exception when check_violation then null;
  end;
  if (select release_id from public.fixture_delivery_current_publication)<>good or
     (select status from public.fixture_delivery_releases where id=bad)<>'building' or
     has_function_privilege('service_role','public.enforce_fixture_delivery_prematch_publication()','execute') then
    raise exception 'publication, candidate status, or permission changed unexpectedly';
  end if;
end
$test$;
\ir ../../supabase/rollbacks/fixture_prematch_publication_fence.sql
