do $rollback$
declare
  rpc regprocedure := 'public.publish_fixture_detail_atomic_v2(bigint,bigint,jsonb,jsonb,jsonb,jsonb)';
  definition text := pg_get_functiondef(rpc);
begin
  if strpos(definition,'-- Begin retained history')=0 then
    raise exception 'unexpected publisher';
  end if;
  execute regexp_replace(definition, E'  -- Begin retained history.*?  -- End retained history\n', '');
  if (select md5(prosrc) from pg_proc where oid=rpc) <> 'ae330de66da0c22d07dac6950e521343' then
    raise exception 'publisher changed since installation';
  end if;
drop trigger retain_repaired_delivery on public.fixture_detail_delivery_status;
drop function operations.retain_repaired_delivery();
drop table operations.historical_player_repairs;
end;
$rollback$;
