begin;

-- Existing acquire and heartbeat RPCs extend the pin after recording a lease.
create or replace function public.enforce_fixture_delivery_release_lifecycle()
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
         and new.pin_expires_at is distinct from old.pin_expires_at
         and not exists (select 1 from public.fixture_delivery_current_publication where release_id = old.id)
         and not (
           old.pin_expires_at > transaction_timestamp()
           and new.pin_expires_at is not null
           and exists (
             select 1 from public.fixture_delivery_release_leases l where l.release_id = old.id
               and l.expires_at = new.pin_expires_at and l.heartbeat_at = transaction_timestamp()
           )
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

commit;
