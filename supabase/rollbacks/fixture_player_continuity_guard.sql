begin;
set local lock_timeout = '5s';
set local statement_timeout = '20s';
select pg_advisory_xact_lock(hashtextextended('fixture_core_source_revision_v1', 0));
-- Coordinate with the existing source lock and move Operations back to its
-- prior reader before rollback. Keep receipts, reviews and incidents.
drop function public.publish_fixture_detail_atomic_v2(bigint,bigint,jsonb,jsonb,jsonb,jsonb);
alter function operations.replace_fixture_detail_unchecked_v1(bigint,bigint,jsonb,jsonb,jsonb,jsonb)
  rename to publish_fixture_detail_atomic_v2;
alter function operations.publish_fixture_detail_atomic_v2(bigint,bigint,jsonb,jsonb,jsonb,jsonb)
  set schema public;
grant execute on function public.publish_fixture_detail_atomic_v2(bigint,bigint,jsonb,jsonb,jsonb,jsonb) to service_role;
commit;
