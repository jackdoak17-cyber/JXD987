begin;
set local lock_timeout = '5s';
set local statement_timeout = '20s';
select pg_advisory_xact_lock(hashtextextended('fixture_core_source_revision_v1', 0));

do $migration$
declare
  target constant regprocedure := 'public.publish_fixture_detail_atomic_v2(bigint,bigint,jsonb,jsonb,jsonb,jsonb)'::regprocedure;
  anchor constant text := E'  if p_snapshot_id is not null\n     and not exists (';
  guard constant text := $guard$  -- The scheduled history exporter has no accepted provider revision.
  -- It can bootstrap detail, but cannot replace an accepted finished fixture.
  if p_snapshot_id is null and (
    exists (
      select 1 from public.fixture_detail_delivery_status
      where fixture_id = p_fixture_id and accepted_snapshot_id is not null
    )
    or exists (
      select 1 from public.fixture_detail_snapshots
      where fixture_id = p_fixture_id and accepted_at is not null
    )
  ) then
    return jsonb_build_object(
      'fixture_id', p_fixture_id, 'deferred', 'verified_snapshot_required'
    );
  end if;

$guard$;
  current_hash text;
  definition text;
begin
  select md5(prosrc), pg_get_functiondef(oid) into strict current_hash, definition
  from pg_proc where oid = target;
  if current_hash = 'ae330de66da0c22d07dac6950e521343' then
    return;
  end if;
  if current_hash <> 'a949594d1ba0637773e4a48bba808c2a' then
    raise exception 'Unexpected fixture detail publisher version: %', current_hash;
  end if;
  execute replace(definition, anchor, guard || anchor);
  if (select md5(prosrc) from pg_proc where oid = target) <> 'ae330de66da0c22d07dac6950e521343' then
    raise exception 'Fixture detail publisher output did not match the verified version';
  end if;
end
$migration$;
commit;
