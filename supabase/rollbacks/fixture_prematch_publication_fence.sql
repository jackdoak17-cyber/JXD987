begin;
drop trigger fixture_delivery_prematch_publication on public.fixture_delivery_releases;
drop function public.enforce_fixture_delivery_prematch_publication();
commit;
