begin;

-- Every publisher must complete this transition before a release can be read.
-- Missing history is allowed. The target fixture and all later kickoffs are not.
create function public.enforce_fixture_delivery_prematch_publication()
returns trigger
language plpgsql
security definer
set search_path = pg_catalog
as $function$
begin
  if new.status = 'published' and exists (
    select 1
      from public.fixture_delivery_metrics m
      left join public.fixture_delivery_schedule s using (release_id, fixture_id)
     where m.release_id = new.id
       and (s.fixture_id is null
            or m.source_max_starting_at >= s.starting_at
            or (m.source_max_starting_at is null and m.metrics->'sample' is distinct from '0'::jsonb))
  ) then
    raise exception 'fixture delivery publication % has non-prematch or unbound metrics', new.id
      using errcode = '23514';
  end if;
  return new;
end
$function$;

revoke all on function public.enforce_fixture_delivery_prematch_publication()
  from public, anon, authenticated, service_role;

create trigger fixture_delivery_prematch_publication
before insert or update of status on public.fixture_delivery_releases
for each row execute function public.enforce_fixture_delivery_prematch_publication();

commit;
