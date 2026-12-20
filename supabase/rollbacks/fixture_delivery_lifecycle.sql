begin;
drop trigger fixture_delivery_no_truncate on public.fixture_delivery_schedule;
drop trigger fixture_delivery_no_truncate on public.fixture_delivery_metrics;
drop trigger fixture_delivery_no_truncate on public.fixture_delivery_releases;
drop trigger fixture_delivery_no_truncate on public.fixture_delivery_current_publication;
drop trigger fixture_delivery_no_pointer_delete on public.fixture_delivery_current_publication;
drop function public.reject_unscoped_fixture_delivery_removal();
drop trigger fixture_projection_insert on public.fixture_delivery_metrics;
drop trigger fixture_projection_update on public.fixture_delivery_metrics;
drop trigger fixture_projection_delete on public.fixture_delivery_metrics;
drop trigger fixture_projection_insert on public.fixture_delivery_schedule;
drop trigger fixture_projection_update on public.fixture_delivery_schedule;
drop trigger fixture_projection_delete on public.fixture_delivery_schedule;
drop trigger fixture_delivery_release_lifecycle on public.fixture_delivery_releases;
drop trigger fixture_delivery_current_lifecycle on public.fixture_delivery_current_publication;
drop function public.enforce_fixture_delivery_projection_lifecycle();
drop function public.enforce_fixture_delivery_release_lifecycle();
drop function public.enforce_fixture_delivery_current_lifecycle();
grant insert, update, delete, truncate, references, trigger
  on public.fixture_delivery_metrics, public.fixture_delivery_schedule,
     public.fixture_delivery_releases, public.fixture_delivery_current_publication
  to service_role;
grant execute on function public.fixture_delivery_gc(timestamptz) to service_role;
commit;
