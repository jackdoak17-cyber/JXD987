-- Preserve the original findings and accepted snapshots. A held decision never counts as agreement.
create table operations.player_history_review (
  fixture_id bigint primary key,
  snapshot_id bigint not null,
  serving_key text not null,
  provider_key text not null,
  disposition text not null check (disposition in ('matched','retained','checking')),
  reason text not null,
  possible_zeros int not null check(possible_zeros>=0),
  first_seen timestamptz not null,
  checked_at timestamptz not null,
  original_key text not null,
  original_serving text not null,
  original_decision text not null,
  original_reason text not null,
  check (disposition='checking' or checked_at >= first_seen + interval '15 minutes')
);
alter table operations.player_history_review enable row level security;
revoke all on operations.player_history_review from public,anon,authenticated,service_role;

-- Existing revisions cover player values, identity, minutes, scores and accepted payloads.
-- Add the fields outside that contract and the finite protection list.
create function operations.player_history_key(fid bigint) returns text
language sql stable set search_path='' as $$
  select md5(jsonb_build_array('history-1',
    (select revision from leaderboard_shadow_v1.player_count_evidence_revisions where fixture_id=fid),
    (select jsonb_agg(jsonb_build_array(team_id,type_id,value) order by team_id,type_id)
       from public.fixture_statistics where fixture_id=fid),
    (select jsonb_agg(jsonb_build_array(player_id,formation_field,formation_position) order by player_id)
       from public.fixture_players where fixture_id=fid),
    (select jsonb_agg(jsonb_build_array(team_id,player_id,type_id,value) order by team_id,player_id,type_id)
       from operations.historical_player_repairs where fixture_id=fid)
  )::text)
$$;
revoke all on function operations.player_history_key(bigint) from public,anon,authenticated,service_role;

create function operations.audit_historical_player_facts_next_v2()
returns table(scanned bigint, outstanding_fixtures bigint, missing_positives numeric,
  differing_counts numeric, first_fixture_id bigint, matched bigint, retained bigint,
  raw_fixtures bigint, raw_missing numeric, raw_different numeric, possible_zeros bigint)
language plpgsql security definer set search_path='' as $$
declare page record;
begin
  select * into strict page from operations.audit_historical_player_facts_next_v1();
  return query
  with classified as materialized (
    select f.*,r.disposition,r.possible_zeros
    from operations.accepted_player_fact_audit_findings f
    left join public.fixture_detail_delivery_status d using(fixture_id)
    left join operations.player_history_review r on r.fixture_id=f.fixture_id
      and r.snapshot_id=d.accepted_snapshot_id and d.provider_finished
      and d.status in ('verified','provider_sparse')
      and r.disposition <> 'checking' and r.checked_at >= now()-interval '10 days'
      and not public.stats_fixture_is_excluded(f.fixture_id)
      and r.serving_key=operations.player_history_key(f.fixture_id)
  )
  select page.scanned, count(*) filter(where disposition is null),
    coalesce(sum(missing_positive_count) filter(where disposition is null),0),
    coalesce(sum(differing_count_value_count) filter(where disposition is null),0),
    min(fixture_id) filter(where disposition is null),
    count(*) filter(where disposition='matched'), count(*) filter(where disposition='retained'),
    page.outstanding_fixtures,page.missing_positives,page.differing_counts,
    coalesce(sum(c.possible_zeros),0)::bigint
  from classified c;
end $$;
revoke all on function operations.audit_historical_player_facts_next_v2() from public,anon,authenticated,service_role;
grant execute on function operations.audit_historical_player_facts_next_v2() to oddssearch_operations_health_writer;

-- Preserve the exact originals, owners and ACLs for guarded rollback.
create table operations.history_rollback_definitions (
  proc regprocedure primary key, original text not null, installed text not null
);
alter table operations.history_rollback_definitions enable row level security;
revoke all on operations.history_rollback_definitions from public,anon,authenticated,service_role;

do $migration$
declare
  rpc regprocedure := 'public.publish_fixture_detail_atomic_v2(bigint,bigint,jsonb,jsonb,jsonb,jsonb)';
  delivery regprocedure := 'operations.retain_repaired_delivery()';
  original_rpc text := pg_get_functiondef(rpc);
  original_delivery text := pg_get_functiondef(delivery);
  marker text := '  -- Begin retained history';
  before_check text := 'if exists (select from operations.historical_player_repairs where fixture_id=old.fixture_id)';
  guard text := $body$
  if exists (select from operations.player_history_review where fixture_id=p_fixture_id) then
    raise exception 'fixture % requires historical comparison before replacement',p_fixture_id;
  end if;
  if exists (
    select l.team_id from jsonb_to_recordset(p_fixture_players)
      l(team_id bigint,player_id bigint,minutes_played int,position_abbr text,position_name text)
    left join jsonb_to_recordset(p_fixture_player_statistics)
      s(team_id bigint,player_id bigint,type_id bigint,value numeric)
      on (s.team_id,s.player_id,s.type_id)=(l.team_id,l.player_id,119)
    where public.player_is_goalkeeper_v1(l.position_abbr,l.position_name)
    group by l.team_id having count(distinct l.player_id)>1
      and sum(greatest(l.minutes_played,s.value))>130
  ) then
    raise exception 'fixture % has two full-match goalkeepers',p_fixture_id;
  end if;
$body$;
begin
  if (select md5(prosrc) from pg_proc where oid=rpc)<>'8e1783eceb5638e02a0431f516ee6213'
    or (select md5(prosrc) from pg_proc where oid=delivery)<>'ac256bfd176455aca5db5165cf730b86'
    or strpos(original_rpc,marker)=0 or strpos(original_delivery,before_check)=0 then
    raise exception 'history contracts changed';
  end if;
  execute replace(original_rpc,marker,guard||marker);
  execute replace(original_delivery,before_check,
    'if (exists (select from operations.player_history_review where fixture_id=old.fixture_id) or exists (select from operations.historical_player_repairs where fixture_id=old.fixture_id))');
  insert into operations.history_rollback_definitions values
    (rpc,original_rpc,pg_get_functiondef(rpc)),(delivery,original_delivery,pg_get_functiondef(delivery));
end
$migration$;
