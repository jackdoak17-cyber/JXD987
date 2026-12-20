begin;

-- PostgREST callers read the delivery projection. The direct, manifest-bound
-- publisher owns writes. Targeted odds reconciliation uses separate tables.
revoke insert, update, delete, truncate, references, trigger
  on public.fixture_delivery_metrics, public.fixture_delivery_schedule,
     public.fixture_delivery_releases, public.fixture_delivery_current_publication
  from service_role;
revoke execute on function public.fixture_delivery_gc(timestamptz) from service_role;

create function public.enforce_fixture_delivery_projection_lifecycle()
returns trigger language plpgsql security definer set search_path = pg_catalog
as $function$
declare
  release_ids uuid[];
  release_row record;
begin
  if tg_op = 'INSERT' then
    select array_agg(distinct release_id) into release_ids from new_projection;
  elsif tg_op = 'UPDATE' then
    select array(select release_id from old_projection union select release_id from new_projection)
      into release_ids;
  else
    select array_agg(distinct release_id) into release_ids from old_projection;
  end if;

  for release_row in
    select r.id, r.status, r.pin_expires_at
      from public.fixture_delivery_releases r
     where r.id = any(release_ids)
     order by r.id
     for no key update
  loop
    if release_row.status = 'building' then
      -- Force a row version, so a concurrent repeatable-read publisher cannot
      -- validate against a snapshot from before this component write.
      update public.fixture_delivery_releases set created_at = created_at where id = release_row.id;
    elsif tg_op <> 'DELETE' or (release_row.status = 'published' and (
      release_row.pin_expires_at is null or release_row.pin_expires_at > statement_timestamp()
      or exists (select 1 from public.fixture_delivery_current_publication where release_id = release_row.id)
      or exists (select 1 from public.fixture_delivery_release_leases
                 where release_id = release_row.id and expires_at > statement_timestamp())
    )) then
      raise exception 'fixture delivery release % has an immutable schedule and metrics projection', release_row.id
        using errcode = '23514';
    end if;
  end loop;
  return null;
end
$function$;

create function public.enforce_fixture_delivery_release_lifecycle()
returns trigger language plpgsql security definer set search_path = pg_catalog
-- A fresh release is absent from table statistics until its build commits.
-- Avoid a nested loop across its 88 metric identities per fixture.
set enable_nestloop = off
as $function$
declare
  counts record;
begin
  if tg_op = 'INSERT' then
    if new.status <> 'building' or new.published_at is not null then
      raise exception 'fixture delivery release must start in building state' using errcode = '23514';
    end if;
    return new;
  end if;
  if old.status = 'published' and (
    new.status <> 'published' or new.published_at is distinct from old.published_at
    or ((new.pin_expires_at is null or old.pin_expires_at is null or new.pin_expires_at > old.pin_expires_at)
         and new.pin_expires_at is distinct from old.pin_expires_at and not exists (
      select 1 from public.fixture_delivery_current_publication where release_id = old.id
    ))
  ) then
    raise exception 'fixture delivery release cannot change published identity or renew a noncurrent pin'
      using errcode = '23514';
  end if;
  if new.status <> 'published' or old.status = 'published' then return new; end if;

  if old.status <> 'building' or new.published_at is distinct from transaction_timestamp() then
    raise exception 'fixture delivery release did not publish from its current build transaction'
      using errcode = '23514';
  end if;
  if new.metadata#>>'{semantic_projection_fingerprint,algorithm_version}'
       is distinct from 'fixture-delivery-v7-strict-prematch' then
    raise exception 'fixture delivery projection algorithm has not passed release admission' using errcode = '23514';
  end if;
  select count(*) schedules into counts
    from public.fixture_delivery_schedule where release_id = new.id;
  if new.schedule_rows is distinct from counts.schedules then
    raise exception 'fixture delivery publication has an incomplete schedule' using errcode = '23514';
  end if;
  select count(*) metrics, count(*) filter (where s.fixture_id is null or
           m.team_id is distinct from (case m.side when 'home' then s.home_team_id else s.away_team_id end)) wrong_team
    into counts
    from public.fixture_delivery_metrics m
    left join public.fixture_delivery_schedule s
      on s.release_id = new.id and s.fixture_id = m.fixture_id
   where m.release_id = new.id;
  if new.metrics_rows is distinct from counts.metrics or counts.wrong_team <> 0
     or not coalesce(case new.metadata#>>'{delivery_components,metrics,state}'
       when 'ready' then counts.metrics = new.schedule_rows::bigint * 88
       when 'unavailable' then counts.metrics = 0
       else false end, false)
  then
    -- Unique release/fixture/team/side/window/mode/scope, venue constraints,
    -- and the team check above make 88 rows per fixture a complete matrix.
    raise exception 'fixture delivery publication has incomplete metric identities' using errcode = '23514';
  end if;
  return new;
end
$function$;

create function public.enforce_fixture_delivery_current_lifecycle()
returns trigger language plpgsql security definer set search_path = pg_catalog
as $function$
begin
  if not exists (
    select 1 from public.fixture_delivery_releases
     where id = new.release_id and status = 'published' and published_at = transaction_timestamp()
  ) then
    raise exception 'fixture delivery pointer requires a release validated in this publication transaction'
      using errcode = '23514';
  end if;
  return new;
end
$function$;

create function public.reject_unscoped_fixture_delivery_removal()
returns trigger language plpgsql set search_path = pg_catalog
as $function$
begin
  raise exception 'fixture delivery requires scoped garbage collection and an atomic pointer swap'
    using errcode = '23514';
end
$function$;

revoke all on function public.enforce_fixture_delivery_projection_lifecycle(),
  public.enforce_fixture_delivery_release_lifecycle(), public.enforce_fixture_delivery_current_lifecycle(),
  public.reject_unscoped_fixture_delivery_removal()
  from public, anon, authenticated, service_role;

create trigger fixture_delivery_release_lifecycle before insert or update of status, published_at, pin_expires_at
  on public.fixture_delivery_releases for each row execute function public.enforce_fixture_delivery_release_lifecycle();
create trigger fixture_delivery_current_lifecycle before insert or update of release_id
  on public.fixture_delivery_current_publication for each row execute function public.enforce_fixture_delivery_current_lifecycle();

create trigger fixture_delivery_no_pointer_delete before delete on public.fixture_delivery_current_publication
  for each statement execute function public.reject_unscoped_fixture_delivery_removal();

do $triggers$
declare
  component text;
begin
  foreach component in array array[
      'fixture_delivery_schedule','fixture_delivery_metrics','fixture_delivery_releases','fixture_delivery_current_publication'
  ] loop
    execute format('create trigger fixture_delivery_no_truncate before truncate on public.%I for each statement execute function public.reject_unscoped_fixture_delivery_removal()', component);
  end loop;
  foreach component in array array['fixture_delivery_schedule','fixture_delivery_metrics'] loop
    execute format('create trigger fixture_projection_insert after insert on public.%I referencing new table as new_projection for each statement execute function public.enforce_fixture_delivery_projection_lifecycle()', component);
    execute format('create trigger fixture_projection_update after update on public.%I referencing old table as old_projection new table as new_projection for each statement execute function public.enforce_fixture_delivery_projection_lifecycle()', component);
    execute format('create trigger fixture_projection_delete after delete on public.%I referencing old table as old_projection for each statement execute function public.enforce_fixture_delivery_projection_lifecycle()', component);
  end loop;
end
$triggers$;

commit;
