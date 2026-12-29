-- Service-internal, finite correction manifest. NULL means an intentionally absent stat.
create table operations.historical_player_repairs (
  fixture_id bigint not null,
  team_id bigint not null,
  player_id bigint not null,
  type_id bigint not null,
  value numeric,
  primary key (fixture_id,team_id,player_id,type_id)
);
alter table operations.historical_player_repairs enable row level security;
revoke all on operations.historical_player_repairs from public, anon, authenticated, service_role;

-- Both normal and forced publication go through this RPC. Preserve its owner and grants.
do $migration$
declare
  rpc regprocedure := 'public.publish_fixture_detail_atomic_v2(bigint,bigint,jsonb,jsonb,jsonb,jsonb)';
  marker text := '  insert into public.players (';
  definition text := pg_get_functiondef(rpc);
  protection text := $body$  -- Begin retained history
  if exists (select from operations.historical_player_repairs where fixture_id=p_fixture_id) then
    if exists (
      select from operations.historical_player_repairs r
      left join jsonb_to_recordset(p_fixture_player_statistics)
        s(team_id bigint, player_id bigint, type_id bigint, value numeric)
        using(team_id,player_id,type_id)
      left join jsonb_to_recordset(p_fixture_players)
        l(team_id bigint, player_id bigint, minutes_played integer)
        on (l.team_id,l.player_id)=(r.team_id,r.player_id)
      where r.fixture_id=p_fixture_id and (
        s.value is distinct from r.value or
        (r.type_id=119 and l.minutes_played is distinct from r.value)
      )
    ) then
      raise exception 'fixture % conflicts with a retained historical correction', p_fixture_id;
    end if;
  end if;
  -- End retained history
$body$;
begin
  if (select md5(prosrc) from pg_proc where oid=rpc) <> 'ae330de66da0c22d07dac6950e521343'
     or strpos(definition,marker)=0 then
    raise exception 'unexpected publisher';
  end if;
  execute replace(definition, marker, protection || marker);
end;
$migration$;

-- The worker records the failed attempt separately. Keep the accepted
-- generation readable during replay and after a refused export.
create function operations.retain_repaired_delivery() returns trigger
language plpgsql security definer set search_path = pg_catalog as $$
begin
  if exists (select from operations.historical_player_repairs where fixture_id=old.fixture_id)
    and not exists (select from public.fixture_stats_quality_exclusions where fixture_id=old.fixture_id)
    and exists (select from public.fixture_detail_snapshots
                where id=old.accepted_snapshot_id and fixture_id=old.fixture_id and quality_status='accepted')
  then
    new.next_revalidation_at := now() + interval '7 days';
    new.status := old.status;
    new.reason_code := old.reason_code;
  end if;
  return new;
end;
$$;
revoke all on function operations.retain_repaired_delivery() from public, anon, authenticated, service_role;
create trigger retain_repaired_delivery before update on public.fixture_detail_delivery_status
for each row when (
  old.status in ('verified','provider_sparse') and new.status in ('running','export_failed','failed','provider_pending')
  and old.provider_finished and new.provider_finished and old.accepted_snapshot_id=new.accepted_snapshot_id
  and old.league_id=new.league_id and old.season_id=new.season_id
) execute function operations.retain_repaired_delivery();
