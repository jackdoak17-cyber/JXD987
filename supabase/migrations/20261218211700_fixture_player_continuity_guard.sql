begin;
set local lock_timeout = '5s';
set local statement_timeout = '20s';
select pg_advisory_xact_lock(hashtextextended('fixture_core_source_revision_v1', 0));

-- Both ordinary statistics writers already use this RPC within the source
-- write fence. Keep the replacement private so the protection cannot be
-- accidentally skipped by continuing to call the previous implementation.
alter function public.publish_fixture_detail_atomic_v2(bigint,bigint,jsonb,jsonb,jsonb,jsonb)
  set schema operations;
alter function operations.publish_fixture_detail_atomic_v2(bigint,bigint,jsonb,jsonb,jsonb,jsonb)
  rename to replace_fixture_detail_unchecked_v1;
revoke all on function operations.replace_fixture_detail_unchecked_v1(bigint,bigint,jsonb,jsonb,jsonb,jsonb)
  from public, anon, authenticated, service_role;

create table if not exists operations.fixture_player_continuity_receipts (
  fixture_id bigint primary key,
  snapshot_id bigint not null,
  appearance_keys jsonb not null,
  statistic_keys jsonb not null,
  published_at timestamptz not null
);
create index if not exists fixture_player_continuity_receipts_recency
  on operations.fixture_player_continuity_receipts (published_at);
create table if not exists operations.fixture_player_continuity_incidents (
  fixture_id bigint primary key,
  prior_snapshot_id bigint,
  candidate_snapshot_id bigint,
  gaps jsonb not null,
  first_seen_at timestamptz not null,
  last_seen_at timestamptz not null,
  resolved_at timestamptz
);
-- Exceptional provider deletions or identity corrections require review of
-- the exact source revision and expected change, never an inferred mapping
-- or a generic switch that can authorise a later provider payload.
create table if not exists operations.fixture_player_continuity_reviews (
  fixture_id bigint not null,
  prior_snapshot_id bigint not null,
  candidate_snapshot_id bigint not null,
  gaps jsonb not null,
  evidence_reference text not null check (length(btrim(evidence_reference)) > 0),
  reviewed_at timestamptz not null default now(),
  primary key (fixture_id, prior_snapshot_id, candidate_snapshot_id)
);
alter table operations.fixture_player_continuity_receipts enable row level security;
alter table operations.fixture_player_continuity_incidents enable row level security;
alter table operations.fixture_player_continuity_incidents
  add column if not exists independent_count_corrections jsonb not null default '[]';
alter table operations.fixture_player_continuity_reviews enable row level security;
revoke all on operations.fixture_player_continuity_receipts,
  operations.fixture_player_continuity_incidents, operations.fixture_player_continuity_reviews
  from public, anon, authenticated, service_role;

-- Partial fact receipts do not advance the accepted full-snapshot pointer.
-- They retain the actual old and new serving values for checked replay and inverse.
create table if not exists operations.fixture_player_partial_count_receipts (
  fixture_id bigint not null,
  player_id bigint not null,
  team_id bigint not null,
  type_id integer not null,
  baseline_snapshot_id bigint not null,
  candidate_snapshot_id bigint not null,
  previous_snapshot_id bigint not null,
  previous_updated_at timestamptz,
  previous_value numeric not null,
  value numeric not null,
  provider_stat_id text not null,
  provider_lineup_id text not null,
  applied_at timestamptz not null,
  reversed_at timestamptz,
  primary key (fixture_id, player_id, team_id, type_id, candidate_snapshot_id)
);
alter table operations.fixture_player_partial_count_receipts enable row level security;
revoke all on operations.fixture_player_partial_count_receipts
  from public, anon, authenticated, service_role;

-- A private, transaction-bound permit identifies the canonical replacement
-- path without trusting a caller-supplied setting. The pair never outlives
-- the publishing transaction and cannot authorise an unrelated fixture.
create table if not exists operations.fixture_player_continuity_write_permits (
  transaction_id xid8 not null,
  fixture_id bigint not null,
  primary key (transaction_id, fixture_id)
);
alter table operations.fixture_player_continuity_write_permits enable row level security;
revoke all on operations.fixture_player_continuity_write_permits from public, anon, authenticated, service_role;

-- Private interface for the sealed missing-only repair after its provider,
-- manifest, fixture and participation checks. Its caller already owns these
-- tables. A permit covers one physical statement, row and operation.
create table if not exists operations.fixture_player_historical_repairs (
  fixture_id bigint not null, player_id bigint not null, type_id integer not null,
  team_id bigint not null, value numeric not null, provider_snapshot_id bigint not null,
  updated_at timestamptz not null, baseline_at timestamptz, added_baseline_key boolean not null,
  primary key (fixture_id,player_id,type_id,updated_at)
);
create table if not exists operations.fixture_player_historical_write_permits (
  transaction_id xid8 not null, operation text not null check (operation in ('INSERT','DELETE')),
  fixture_id bigint not null, player_id bigint not null, type_id integer not null,
  team_id bigint not null, value numeric not null, provider_snapshot_id bigint not null,
  updated_at timestamptz not null, primary key (transaction_id,fixture_id,player_id,type_id)
);
alter table operations.fixture_player_historical_repairs enable row level security;
alter table operations.fixture_player_historical_write_permits enable row level security;
revoke all on operations.fixture_player_historical_repairs,operations.fixture_player_historical_write_permits
  from public, anon, authenticated, service_role;

-- A prepared row and its continuity receipt must commit with the physical
-- change. Even a faulty caller cannot commit a partial batch.
create or replace function operations.require_consumed_historical_player_permit_v1()
returns trigger language plpgsql security definer set search_path='' as $check$
begin
  if exists(select 1 from operations.fixture_player_historical_write_permits
      where (transaction_id,fixture_id,player_id,type_id)=(new.transaction_id,new.fixture_id,new.player_id,new.type_id)) then
    raise exception 'Historical player permit was not consumed by its exact fact';
  end if;
  return null;
end
$check$;
revoke all on function operations.require_consumed_historical_player_permit_v1() from public,anon,authenticated,service_role;
create constraint trigger historical_player_permit_must_be_consumed
after insert on operations.fixture_player_historical_write_permits deferrable initially deferred
for each row execute function operations.require_consumed_historical_player_permit_v1();

create or replace function operations.prepare_historical_player_fact_v1(
  p_inverse boolean, p_fixture bigint, p_player bigint, p_type integer, p_team bigint,
  p_value numeric, p_snapshot bigint, p_stamp timestamptz)
returns void language plpgsql security invoker set search_path='' as $repair$
declare
  baseline operations.fixture_player_continuity_receipts%rowtype;
  receipt operations.fixture_player_historical_repairs%rowtype;
  fact jsonb := jsonb_build_object('player_id',p_player,'team_id',p_team,'type_id',p_type,'value',p_value);
  identity jsonb := fact - 'value' - 'team_id';
  append_key boolean;
  provider_proved boolean;
begin
  if p_inverse is null or p_value is null or p_stamp is null or not
    pg_try_advisory_xact_lock(hashtextextended('fixture_core_source_revision_v1',0)) then
    raise exception 'Historical repair input or source fence unavailable';
  end if;
  perform 1 from public.fixtures where id=p_fixture for update nowait;
  perform 1 from public.fixture_detail_delivery_status d
    join public.fixture_detail_snapshots s on (s.id,s.fixture_id)=(d.accepted_snapshot_id,d.fixture_id)
    join public.fixture_players a on (a.fixture_id,a.player_id,a.team_id)=(d.fixture_id,p_player,p_team)
    where d.fixture_id=p_fixture and d.accepted_snapshot_id=p_snapshot and s.accepted_at is not null
      and a.minutes_played>0 and not public.stats_fixture_is_excluded(p_fixture)
    for share of d,s,a nowait;
  if not found or exists (select 1 from operations.fixture_player_continuity_incidents
    where fixture_id=p_fixture and resolved_at is null)
    or exists (select 1 from operations.fixture_player_partial_count_receipts
    where fixture_id=p_fixture and player_id=p_player and type_id=p_type and reversed_at is null) then
    raise exception 'Historical repair source, participation or outstanding decision changed';
  end if;
  -- Independently corroborate every matching provider detail. A malformed,
  -- disagreeing or absent value keeps the existing decision in force.
  select count(*)>0 and bool_and(coalesce(
      (l->>'id')::bigint>0 and (d->>'id')::bigint>0
      and coalesce(l#>>'{player,id}',p_player::text)=p_player::text
      and coalesce(d->>'player_id',p_player::text)=p_player::text
      and coalesce(d->>'team_id',p_team::text)=p_team::text
      and scalar.value::numeric=p_value,false))
    into provider_proved
    from public.fixture_detail_snapshots s
    cross join lateral jsonb_array_elements(s.payload->'lineups') l
    cross join lateral jsonb_array_elements(l->'details') d
    cross join lateral (select coalesce(nullif(d->'data','null'),d->'value') raw) payload
    cross join lateral (select case jsonb_typeof(payload.raw)
      when 'object' then payload.raw->>'value' else payload.raw#>>'{}' end value) scalar
    where (s.id,s.fixture_id)=(p_snapshot,p_fixture)
      and l->>'player_id'=p_player::text and l->>'team_id'=p_team::text
      and coalesce(d->>'type_id',d#>>'{type,id}')=p_type::text;
  if not provider_proved then raise exception 'Accepted provider scalar does not corroborate historical fact'; end if;
  select * into baseline from operations.fixture_player_continuity_receipts where fixture_id=p_fixture for update nowait;
  if found and (baseline.snapshot_id<>p_snapshot or not baseline.appearance_keys @>
       jsonb_build_array(jsonb_build_object('player_id',p_player,'team_id',p_team))
       or exists(select 1 from jsonb_array_elements(baseline.statistic_keys) k
                 where k @> identity and k<>fact)) then
    raise exception 'Historical repair would contradict continuity baseline';
  end if;
  insert into operations.fixture_player_historical_write_permits values
    (pg_current_xact_id(),case when p_inverse then 'DELETE' else 'INSERT' end,
     p_fixture,p_player,p_type,p_team,p_value,p_snapshot,p_stamp);
  if p_inverse then
    delete from operations.fixture_player_historical_repairs
      where (fixture_id,player_id,type_id,team_id,value,provider_snapshot_id,updated_at)=
            (p_fixture,p_player,p_type,p_team,p_value,p_snapshot,p_stamp) returning * into strict receipt;
    if receipt.baseline_at is distinct from baseline.published_at or
       (baseline.fixture_id is not null and not baseline.statistic_keys @> jsonb_build_array(fact)) then
      raise exception 'Continuity receipt advanced since this repair';
    end if;
    if receipt.added_baseline_key then
      update operations.fixture_player_continuity_receipts
        set statistic_keys=(select coalesce(jsonb_agg(k order by ord),'[]') from
            jsonb_array_elements(statistic_keys) with ordinality e(k,ord) where k<>fact)
        where fixture_id=p_fixture;
    end if;
  else
    append_key := baseline.fixture_id is not null and not baseline.statistic_keys @> jsonb_build_array(fact);
    if append_key then
      update operations.fixture_player_continuity_receipts set statistic_keys=statistic_keys||jsonb_build_array(fact)
      where fixture_id=p_fixture;
    end if;
    insert into operations.fixture_player_historical_repairs values
      (p_fixture,p_player,p_type,p_team,p_value,p_snapshot,p_stamp,baseline.published_at,append_key);
  end if;
end
$repair$;
revoke all on function operations.prepare_historical_player_fact_v1(boolean,bigint,bigint,integer,bigint,numeric,bigint,timestamptz)
  from public,anon,authenticated,service_role;

create or replace function operations.enforce_fixture_player_continuity_writer_v1()
returns trigger
language plpgsql
security definer
set search_path = ''
as $$
declare
  touched bigint[];
  changed bigint;
  matched bigint;
  transition_name text;
begin
  if tg_relid='public.fixture_player_statistics'::regclass and tg_op in ('INSERT','DELETE')
      and exists(select 1 from operations.fixture_player_historical_write_permits
                 where transaction_id=pg_current_xact_id()) then
    transition_name:=case tg_op when 'INSERT' then 'incoming' else 'outgoing' end;
    execute format('select count(*) from %I',transition_name) into changed;
    execute format('delete from operations.fixture_player_historical_write_permits p using %I r
      where p.transaction_id=pg_current_xact_id() and p.operation=$1 and
      (p.fixture_id,p.player_id,p.type_id,p.team_id,p.value,p.provider_snapshot_id,p.updated_at)=
      (r.fixture_id,r.player_id,r.type_id,r.team_id,r.value,r.provider_snapshot_id,r.updated_at)',transition_name)
      using tg_op;
    get diagnostics matched=row_count;
    if changed>0 and matched=changed then return null; end if;
    raise exception using errcode='23514',message='Historical repair statement differs from its authorized rows';
  end if;
  case tg_op
    when 'INSERT' then select array(select distinct fixture_id from incoming) into touched;
    when 'DELETE' then select array(select distinct fixture_id from outgoing) into touched;
    else select array(select fixture_id from outgoing union select fixture_id from incoming) into touched;
  end case;

  if exists (
    select 1 from unnest(touched) f(fixture_id)
    where not exists (
      select 1 from operations.fixture_player_continuity_write_permits p
      where p.transaction_id = pg_current_xact_id() and p.fixture_id = f.fixture_id
    )
    and (
      exists (select 1 from operations.fixture_player_continuity_receipts r where r.fixture_id = f.fixture_id)
      or exists (select 1 from public.fixture_detail_delivery_status d
                 where d.fixture_id = f.fixture_id and d.accepted_snapshot_id is not null)
      or exists (select 1 from public.fixture_detail_snapshots s
                 where s.fixture_id = f.fixture_id and s.accepted_at is not null)
    )
  ) then
    raise exception using errcode = '23514',
      message = 'Verified fixture player facts require the snapshot-aware publisher';
  end if;
  return null;
end
$$;
revoke all on function operations.enforce_fixture_player_continuity_writer_v1()
  from public, anon, authenticated, service_role;

create trigger fixture_players_continuity_insert after insert on public.fixture_players
  referencing new table as incoming for each statement execute function operations.enforce_fixture_player_continuity_writer_v1();
create trigger fixture_players_continuity_update after update on public.fixture_players
  referencing old table as outgoing new table as incoming for each statement execute function operations.enforce_fixture_player_continuity_writer_v1();
create trigger fixture_players_continuity_delete after delete on public.fixture_players
  referencing old table as outgoing for each statement execute function operations.enforce_fixture_player_continuity_writer_v1();
create trigger fixture_player_stats_continuity_insert after insert on public.fixture_player_statistics
  referencing new table as incoming for each statement execute function operations.enforce_fixture_player_continuity_writer_v1();
create trigger fixture_player_stats_continuity_update after update on public.fixture_player_statistics
  referencing old table as outgoing new table as incoming for each statement execute function operations.enforce_fixture_player_continuity_writer_v1();
create trigger fixture_player_stats_continuity_delete after delete on public.fixture_player_statistics
  referencing old table as outgoing for each statement execute function operations.enforce_fixture_player_continuity_writer_v1();

create or replace function operations.fixture_provider_lineup_identities_v1(p_payload jsonb)
returns table(lineup_id text, team_id text, player_id text, embedded_player_id text)
language sql immutable
set search_path = ''
as $$
  select l->>'id', l->>'team_id', l->>'player_id', l#>>'{player,id}'
  from jsonb_array_elements(
    case when jsonb_typeof(p_payload->'lineups') = 'array'
      then p_payload->'lineups' else '[]'::jsonb end
  ) l
  where l->>'id' is not null and l->>'team_id' is not null
$$;
revoke all on function operations.fixture_provider_lineup_identities_v1(jsonb) from public, anon, authenticated, service_role;

create or replace function operations.fixture_provider_stat_identities_v1(p_payload jsonb)
returns table(lineup_id text, stat_id text, team_id text, type_id text, player_id text)
language sql immutable
set search_path = ''
as $$
  select l->>'id', d->>'id', coalesce(d->>'team_id', l->>'team_id'), d->>'type_id', d->>'player_id'
  from jsonb_array_elements(
    case when jsonb_typeof(p_payload->'lineups') = 'array'
      then p_payload->'lineups' else '[]'::jsonb end
  ) l
  cross join lateral jsonb_array_elements(
    case when jsonb_typeof(l->'details') = 'array'
      then l->'details' else '[]'::jsonb end
  ) d
  where l->>'id' is not null and d->>'id' is not null
$$;
revoke all on function operations.fixture_provider_stat_identities_v1(jsonb) from public, anon, authenticated, service_role;

-- A direct numeric fact needs stable provider record identity and explicit
-- player/team agreement at both levels. Ambiguous or duplicate IDs, structured
-- values and failed normalisation are never admissible evidence.
create or replace function operations.fixture_provider_explicit_counts_v1(p_payload jsonb)
returns table(lineup_id text, stat_id text, team_id text, player_id text, type_id text, value numeric)
language sql immutable
set search_path = ''
as $$
  with lineups as (
    select l as raw, l->>'id' as lineup_id, l->>'team_id' as team_id, l->>'player_id' as player_id,
      count(*) over (partition by l->>'id') as lineup_id_uses,
      count(*) over (partition by l->>'player_id',l->>'team_id') as player_team_uses
    from jsonb_array_elements(
      case when jsonb_typeof(p_payload->'lineups') = 'array'
        then p_payload->'lineups' else '[]'::jsonb end
    ) l
  ), details as (
    select l.lineup_id, l.team_id, l.player_id, l.lineup_id_uses, l.player_team_uses,
      l.raw#>>'{player,id}' as embedded_player_id,
      d->>'id' as stat_id, d->>'type_id' as type_id,
      d->>'player_id' as detail_player_id, d->>'team_id' as detail_team_id,
      d#>'{data,value}' as raw_value,
      count(*) over (partition by d->>'id') as record_id_uses,
      count(*) over (partition by l.lineup_id,d->>'type_id') as type_uses
    from lineups l
    cross join lateral jsonb_array_elements(
      case when jsonb_typeof(l.raw->'details') = 'array'
        then l.raw->'details' else '[]'::jsonb end
    ) d
  )
  select details.lineup_id, details.stat_id, details.team_id, details.player_id, details.type_id,
    case when jsonb_typeof(raw_value) = 'number' then (raw_value::text)::numeric else null end
  from details
  where lineup_id is not null and stat_id is not null and type_id is not null
    and lineup_id_uses = 1 and player_team_uses = 1 and record_id_uses = 1 and type_uses = 1
    and player_id = detail_player_id and team_id = detail_team_id
    and (embedded_player_id is null or embedded_player_id = player_id)
    and jsonb_typeof(raw_value) = 'number'
$$;
revoke all on function operations.fixture_provider_explicit_counts_v1(jsonb)
  from public, anon, authenticated, service_role;

-- Called only by the guarded fixture transaction, after independent raw proof.
-- Validate against the original accepted fact or the last exact partial write.
create function operations.apply_fixture_player_proved_counts_v1(
  p_fixture_id bigint, p_baseline bigint, p_candidate bigint, p_values jsonb
)
returns integer
language plpgsql
set search_path = ''
as $partial$
declare
  written integer;
  written_at timestamptz := clock_timestamp();
begin
  if p_candidate <= p_baseline or jsonb_array_length(p_values)=0
    or not exists (
      select 1 from operations.fixture_player_continuity_incidents incident
      where (incident.fixture_id,incident.prior_snapshot_id,incident.candidate_snapshot_id)=
            (p_fixture_id,p_baseline,p_candidate)
        and incident.resolved_at is null
        and incident.independent_count_corrections=p_values
    ) then
    return 0;
  end if;
  insert into operations.fixture_player_continuity_write_permits (transaction_id, fixture_id)
  values (pg_current_xact_id(), p_fixture_id);
  with proved as materialized (
    select c.*,
      coalesce(prior.value,c.prior_value) as current_value,
      coalesce(prior.candidate_snapshot_id,p_baseline) as current_snapshot_id
    from jsonb_to_recordset(p_values)
      c(player_id bigint, team_id bigint, type_id integer, prior_value numeric, value numeric, stat_id text, lineup_id text)
    left join lateral (
      select r.value,r.candidate_snapshot_id
      from operations.fixture_player_partial_count_receipts r
      where (r.fixture_id,r.player_id,r.team_id,r.type_id)=(p_fixture_id,c.player_id,c.team_id,c.type_id)
        and r.baseline_snapshot_id=p_baseline and r.reversed_at is null
      order by r.candidate_snapshot_id desc
      limit 1
    ) prior on true
    where p_candidate > coalesce(prior.candidate_snapshot_id,p_baseline)
      and not exists (
        select 1 from operations.fixture_player_partial_count_receipts prior_attempt
        where (prior_attempt.fixture_id,prior_attempt.player_id,prior_attempt.team_id,prior_attempt.type_id,
               prior_attempt.candidate_snapshot_id) = (p_fixture_id,c.player_id,c.team_id,c.type_id,p_candidate)
      )
  ), current_facts as materialized (
    select proved.*, s.updated_at as previous_updated_at
    from proved
    join public.fixture_player_statistics s on (s.fixture_id,s.player_id,s.team_id,s.type_id)=
      (p_fixture_id,proved.player_id,proved.team_id,proved.type_id)
    where s.value=proved.current_value and s.provider_snapshot_id=proved.current_snapshot_id
      and s.value is distinct from proved.value
  ), changed as (
    update public.fixture_player_statistics s
      set value=c.value, provider_snapshot_id=p_candidate, updated_at=written_at
    from current_facts c
    where (s.fixture_id,s.player_id,s.team_id,s.type_id)=(p_fixture_id,c.player_id,c.team_id,c.type_id)
      and s.value=c.current_value and s.provider_snapshot_id=c.current_snapshot_id
      and s.updated_at is not distinct from c.previous_updated_at
    returning s.player_id,s.team_id,s.type_id,c.current_snapshot_id,c.previous_updated_at,c.current_value,s.value,c.stat_id,c.lineup_id
  )
  insert into operations.fixture_player_partial_count_receipts
    (fixture_id,player_id,team_id,type_id,baseline_snapshot_id,candidate_snapshot_id,
     previous_snapshot_id,previous_updated_at,previous_value,value,provider_stat_id,provider_lineup_id,applied_at)
  select p_fixture_id,player_id,team_id,type_id,p_baseline,p_candidate,current_snapshot_id,
    previous_updated_at,current_value,value,stat_id,lineup_id,written_at
  from changed;
  get diagnostics written = row_count;
  delete from operations.fixture_player_continuity_write_permits permit
  where permit.transaction_id=pg_current_xact_id() and permit.fixture_id=p_fixture_id;
  return written;
end
$partial$;
revoke all on function operations.apply_fixture_player_proved_counts_v1(bigint,bigint,bigint,jsonb)
  from public, anon, authenticated, service_role;

create function public.publish_fixture_detail_atomic_v2(
  p_fixture_id bigint, p_snapshot_id bigint, p_players jsonb,
  p_fixture_players jsonb, p_fixture_statistics jsonb,
  p_fixture_player_statistics jsonb
)
returns jsonb
language plpgsql
security definer
set search_path = ''
as $$
<<publish>>
declare
  baseline_snapshot_id bigint;
  accepted_snapshot_id bigint;
  latest_partial_snapshot_id bigint;
  partial_count integer := 0;
  prior_payload jsonb;
  baseline_snapshot_accepted boolean;
  candidate_payload jsonb;
  candidate_finished boolean := false;
  prior_appearances jsonb;
  prior_statistics jsonb;
  candidate_appearances jsonb;
  candidate_statistics jsonb;
  candidate_stat_values jsonb;
  gaps_found jsonb;
  verified_corrections jsonb := '[]';
  result jsonb;
  observed_at timestamptz := clock_timestamp();
begin
  -- Compare and publish under the same fixture lock used by the original RPC.
  perform 1 from public.fixtures where id = p_fixture_id for update;
  if p_snapshot_id is not null then
    select payload, upper(coalesce(provider_status, '')) in ('FT','AET','FT_PEN','FTP','PEN','FINISHED','ENDED')
      into candidate_payload, candidate_finished
    from public.fixture_detail_snapshots
    where id = p_snapshot_id and fixture_id = p_fixture_id;
    if not found then
      raise exception using errcode = '23503', message = 'Fixture detail continuity snapshot does not match fixture';
    end if;
  end if;

  select d.accepted_snapshot_id into accepted_snapshot_id
    from public.fixture_detail_delivery_status d where d.fixture_id = p_fixture_id;
  select r.snapshot_id, r.appearance_keys, r.statistic_keys
    into baseline_snapshot_id, prior_appearances, prior_statistics
    from operations.fixture_player_continuity_receipts r where r.fixture_id = p_fixture_id;
  if not found then
    -- Initial deployment has no continuity receipt. Seed the comparison
    -- from serving rows with positive proof of an accepted source revision.
    baseline_snapshot_id := accepted_snapshot_id;
    select coalesce(jsonb_agg(jsonb_build_object('player_id', a.player_id, 'team_id', a.team_id)), '[]')
      into prior_appearances
      from public.fixture_players a join public.fixture_detail_snapshots s
        on s.id = a.provider_snapshot_id and s.fixture_id = a.fixture_id and s.accepted_at is not null
      where a.fixture_id = p_fixture_id;
    select coalesce(jsonb_agg(jsonb_build_object('player_id', f.player_id, 'team_id', f.team_id, 'type_id', f.type_id, 'value', f.value)), '[]')
      into prior_statistics
      from public.fixture_player_statistics f join public.fixture_detail_snapshots s
        on s.id = f.provider_snapshot_id and s.fixture_id = f.fixture_id and s.accepted_at is not null
      where f.fixture_id = p_fixture_id and f.value is not null;
  end if;
  -- A delayed writer may still hold an older payload for this fixture. Once
  -- a newer revision has been served, replaying the older snapshot cannot
  -- become a provider correction or reopen the latest incident.
  select max(r.candidate_snapshot_id) into latest_partial_snapshot_id
    from operations.fixture_player_partial_count_receipts r
    where r.fixture_id = p_fixture_id and r.baseline_snapshot_id = publish.baseline_snapshot_id and r.reversed_at is null;
  if p_snapshot_id < greatest(baseline_snapshot_id, accepted_snapshot_id, latest_partial_snapshot_id) then
    return jsonb_build_object('fixture_id', p_fixture_id, 'deferred', 'stale_provider_revision');
  end if;
  if baseline_snapshot_id is not null then
    select payload, accepted_at is not null into prior_payload, baseline_snapshot_accepted
    from public.fixture_detail_snapshots
      where id = baseline_snapshot_id and fixture_id = p_fixture_id;
  end if;

  select coalesce(jsonb_agg(distinct jsonb_build_object('player_id', a.player_id, 'team_id', a.team_id)), '[]')
    into candidate_appearances
    from jsonb_to_recordset(coalesce(p_fixture_players, '[]')) a(player_id bigint, team_id bigint)
    where a.player_id is not null and a.team_id is not null;
  select coalesce(jsonb_agg(distinct jsonb_build_object('player_id', f.player_id, 'team_id', f.team_id, 'type_id', f.type_id)), '[]')
    into candidate_statistics
    from jsonb_to_recordset(coalesce(p_fixture_player_statistics, '[]')) f(player_id bigint, team_id bigint, type_id integer, value numeric)
    where f.player_id is not null and f.team_id is not null and f.type_id is not null and f.value is not null;

  select coalesce(jsonb_agg(distinct jsonb_build_object(
      'player_id', f.player_id, 'team_id', f.team_id, 'type_id', f.type_id, 'value', f.value
    )), '[]')
    into candidate_stat_values
    from jsonb_to_recordset(coalesce(p_fixture_player_statistics, '[]')) f(player_id bigint, team_id bigint, type_id integer, value numeric)
    where f.player_id is not null and f.team_id is not null and f.type_id is not null and f.value is not null;

  with missing_appearances as (
    select value from jsonb_array_elements(prior_appearances)
    except
    select value from jsonb_array_elements(candidate_appearances)
  ), missing_statistics as (
    select stat - 'value' as value
    from jsonb_array_elements(prior_statistics) stat
    where not exists (
        select 1 from jsonb_array_elements(candidate_statistics) current_stat
        where current_stat = stat - 'value'
      )
      and not (
        -- A previously verified zero may use ordinary provider omission.
        -- Even complete coverage alone cannot turn a prior positive into zero.
        candidate_finished and (stat->>'value')::numeric = 0
        and exists (
          select 1 from public.player_stats_metric_contract contract
          where contract.enabled and contract.zero_safe and contract.value_semantics = 'count'
            and (stat->>'type_id')::integer = any(contract.source_type_ids)
        )
        and exists (
          select 1 from jsonb_to_recordset(coalesce(p_fixture_players, '[]'))
            appearance(player_id bigint, team_id bigint, minutes_played integer)
          where appearance.player_id = (stat->>'player_id')::bigint
            and appearance.team_id = (stat->>'team_id')::bigint and appearance.minutes_played > 0
        )
        and exists (
          select 1 from jsonb_to_recordset(candidate_stat_values)
            witness(team_id bigint, type_id integer, value numeric)
          where witness.team_id = (stat->>'team_id')::bigint
            and witness.type_id = (stat->>'type_id')::integer and witness.value > 0
        )
      )
  ), unverified_value_changes as (
    select value from jsonb_array_elements(prior_statistics) where p_snapshot_id is null
    except
    select value from jsonb_array_elements(candidate_stat_values)
  ), identity_conflicts as (
    select distinct jsonb_build_object('lineup_id', old.lineup_id, 'team_id', old.team_id,
      'prior_player_id', old.player_id, 'incoming_player_id', new.player_id,
      'incoming_embedded_player_id', new.embedded_player_id) as value
    from operations.fixture_provider_lineup_identities_v1(prior_payload) old
    join operations.fixture_provider_lineup_identities_v1(candidate_payload) new
      using (lineup_id, team_id)
    where old.player_id is not null
      and (old.player_id is distinct from new.player_id
        or (new.embedded_player_id is not null and new.embedded_player_id is distinct from new.player_id))
  ), statistic_conflicts as (
    select distinct jsonb_build_object('stat_id', old.stat_id, 'lineup_id', old.lineup_id,
      'incoming_lineup_id', new.lineup_id, 'prior_team_id', old.team_id, 'incoming_team_id', new.team_id,
      'prior_type_id', old.type_id, 'incoming_type_id', new.type_id,
      'prior_player_id', old.player_id, 'incoming_player_id', new.player_id) as value
    from operations.fixture_provider_stat_identities_v1(prior_payload) old
    join operations.fixture_provider_stat_identities_v1(candidate_payload) new using (stat_id)
    where old.team_id is distinct from new.team_id or old.type_id is distinct from new.type_id
       or old.lineup_id is distinct from new.lineup_id
       or (old.player_id is not null and old.player_id is distinct from new.player_id)
  )
  select jsonb_build_object(
    'appearances', coalesce((select jsonb_agg(value order by value) from missing_appearances), '[]'),
    'statistics', coalesce((select jsonb_agg(value order by value) from missing_statistics), '[]'),
    'identities', coalesce((select jsonb_agg(value order by value) from identity_conflicts), '[]'),
    'statistic_identities', coalesce((select jsonb_agg(value order by value) from statistic_conflicts), '[]'),
    'unverified_value_changes', coalesce((select jsonb_agg(value order by value) from unverified_value_changes), '[]')
  ) into gaps_found;

  if gaps_found <> '{"appearances":[],"statistics":[],"identities":[],"statistic_identities":[],"unverified_value_changes":[]}'::jsonb
    and not exists (
      select 1 from operations.fixture_player_continuity_reviews r
      where r.fixture_id = p_fixture_id and r.prior_snapshot_id = baseline_snapshot_id
        and r.candidate_snapshot_id = p_snapshot_id and r.gaps = gaps_found
    ) then
    -- Prove exact independent corrections while keeping the raw revision pending.
    if candidate_finished and baseline_snapshot_accepted and p_snapshot_id > baseline_snapshot_id then
      -- Materialise the small set of changed provider facts before looking up
      -- normalised values. A JSON recordset's generic cardinality estimates
      -- can otherwise make the planner repeatedly scan each whole snapshot.
      with provider_changes as materialized (
        select old.player_id, old.team_id, old.type_id, old.stat_id, old.lineup_id,
          old.value as prior_value, incoming.value
        from operations.fixture_provider_explicit_counts_v1(prior_payload) old
        join operations.fixture_provider_explicit_counts_v1(candidate_payload) incoming
          using (lineup_id, stat_id, team_id, player_id, type_id)
        where old.value <> incoming.value and incoming.value >= 0 and trunc(incoming.value) = incoming.value
          and old.type_id not in ('52','79','200001')
      ), previous as materialized (
        select * from jsonb_to_recordset(prior_statistics)
          fact(player_id bigint, team_id bigint, type_id integer, value numeric)
      ), proposed as materialized (
        select fact.player_id, fact.team_id, fact.type_id, min(fact.value) as value
        from jsonb_to_recordset(candidate_stat_values)
          fact(player_id bigint, team_id bigint, type_id integer, value numeric)
        group by fact.player_id, fact.team_id, fact.type_id
        having count(*) = 1
      ), unchanged_appearance as materialized (
        select appearance.player_id, appearance.team_id
        from jsonb_to_recordset(coalesce(p_fixture_players,'[]'))
          appearance(player_id bigint, team_id bigint, minutes_played integer)
        join public.fixture_players prior
          on prior.fixture_id = p_fixture_id and prior.player_id = appearance.player_id
          and prior.team_id = appearance.team_id and prior.minutes_played = appearance.minutes_played
        where appearance.minutes_played > 0
        group by appearance.player_id, appearance.team_id
      ), suspect_players as materialized (
        select id
        from jsonb_array_elements((gaps_found->'identities') || (gaps_found->'statistic_identities')) k
        cross join lateral (values (k->>'prior_player_id'), (k->>'incoming_player_id')) players(id)
        where id is not null
      )
      select coalesce(jsonb_agg(jsonb_build_object(
        'player_id', previous.player_id, 'team_id', previous.team_id,
        'type_id', previous.type_id, 'prior_value', change.prior_value,
        'value', change.value, 'stat_id', change.stat_id, 'lineup_id', change.lineup_id
      ) order by previous.player_id,previous.team_id,previous.type_id), '[]')
      into verified_corrections
      from provider_changes change
      join previous on previous.player_id::text = change.player_id and previous.team_id::text = change.team_id
        and previous.type_id::text = change.type_id and previous.value = change.prior_value
      join proposed on (proposed.player_id, proposed.team_id, proposed.type_id) =
        (previous.player_id, previous.team_id, previous.type_id)
      join unchanged_appearance on (unchanged_appearance.player_id, unchanged_appearance.team_id) =
        (previous.player_id, previous.team_id)
      where proposed.value = change.value
        and not exists (select 1 from suspect_players suspect where suspect.id = change.player_id)
        and exists (
          select 1 from public.player_stats_metric_contract contract
          where contract.enabled and contract.zero_safe and contract.value_semantics = 'count'
            and previous.type_id = any(contract.source_type_ids)
        );
    end if;
    insert into operations.fixture_player_continuity_incidents as i
      (fixture_id, prior_snapshot_id, candidate_snapshot_id, gaps, independent_count_corrections, first_seen_at, last_seen_at)
    values (p_fixture_id, baseline_snapshot_id, p_snapshot_id, gaps_found, verified_corrections, observed_at, observed_at)
    on conflict (fixture_id) do update set
      prior_snapshot_id = excluded.prior_snapshot_id,
      candidate_snapshot_id = excluded.candidate_snapshot_id,
      gaps = excluded.gaps,
      independent_count_corrections = excluded.independent_count_corrections,
      first_seen_at = case when i.resolved_at is null then i.first_seen_at else excluded.first_seen_at end,
      last_seen_at = excluded.last_seen_at,
      resolved_at = null;
    if jsonb_array_length(verified_corrections) > 0
      and accepted_snapshot_id = baseline_snapshot_id
      and not public.stats_fixture_is_excluded(p_fixture_id)
      and exists (
        select 1 from operations.fixture_player_continuity_receipts r
        where r.fixture_id = p_fixture_id and r.snapshot_id = baseline_snapshot_id
      ) then
      partial_count := operations.apply_fixture_player_proved_counts_v1(
        p_fixture_id, baseline_snapshot_id, p_snapshot_id, verified_corrections
      );
      if partial_count > 0 then
        -- Refresh only players actually changed. The source-row triggers keep
        -- normal fixture and leaderboard publication in the same transaction.
        perform public.refresh_player_stats_season_eligible(
          f.league_id::integer, f.season_id::integer, applied.player_id, null
        )
        from public.fixtures f
        cross join (
          select distinct r.player_id
          from operations.fixture_player_partial_count_receipts r
          where r.fixture_id = p_fixture_id and r.candidate_snapshot_id = p_snapshot_id
        ) applied
        where f.id = p_fixture_id;
      end if;
    end if;
    return jsonb_build_object('fixture_id', p_fixture_id, 'deferred', 'player_fact_continuity',
      'independent_count_corrections_applied', partial_count);
  end if;

  -- A snapshotless refresh can never replace verified detail or clear its
  -- provenance. A no-change refresh is a quiet deferral.
  if p_snapshot_id is null and (baseline_snapshot_id is not null
      or jsonb_array_length(prior_appearances) > 0 or jsonb_array_length(prior_statistics) > 0
      or exists (select 1 from public.fixture_detail_snapshots s
                 where s.fixture_id = p_fixture_id and s.accepted_at is not null)) then
    return jsonb_build_object('fixture_id', p_fixture_id, 'deferred', 'verified_snapshot_required');
  end if;

  insert into operations.fixture_player_continuity_write_permits (transaction_id, fixture_id)
    values (pg_current_xact_id(), p_fixture_id);
  result := operations.replace_fixture_detail_unchecked_v1(
    p_fixture_id, p_snapshot_id, p_players, p_fixture_players, p_fixture_statistics, p_fixture_player_statistics
  );
  delete from operations.fixture_player_continuity_write_permits p
    where p.transaction_id = pg_current_xact_id() and p.fixture_id = p_fixture_id;
  -- Snapshot provenance is essential. A legacy transaction without a snapshot
  -- may keep existing facts, but cannot establish a new verified baseline.
  if p_snapshot_id is not null then
    insert into operations.fixture_player_continuity_receipts
      (fixture_id, snapshot_id, appearance_keys, statistic_keys, published_at)
    values (p_fixture_id, p_snapshot_id, candidate_appearances, candidate_stat_values, observed_at)
    on conflict (fixture_id) do update set snapshot_id = excluded.snapshot_id,
      appearance_keys = excluded.appearance_keys, statistic_keys = excluded.statistic_keys,
      published_at = excluded.published_at;
    update operations.fixture_player_continuity_incidents
      set resolved_at = observed_at where fixture_id = p_fixture_id and resolved_at is null;
  end if;
  return result;
end
$$;
revoke all on function public.publish_fixture_detail_atomic_v2(bigint,bigint,jsonb,jsonb,jsonb,jsonb)
  from public, anon, authenticated;
grant execute on function public.publish_fixture_detail_atomic_v2(bigint,bigint,jsonb,jsonb,jsonb,jsonb) to service_role;

-- Derive disputed fact coordinates independently of the effective serving
-- value. A null statistic type means a participation/identity dispute and
-- therefore affects that player's complete history observation for the match.
create or replace view operations.fixture_player_continuity_unresolved_keys_v1 as
with active as (
  select fixture_id,gaps
  from operations.fixture_player_continuity_incidents
  where resolved_at is null
), coordinates as (
  select a.fixture_id,k->>'player_id' as player_id,k->>'team_id' as team_id,k->>'type_id' as type_id
  from active a
  cross join lateral jsonb_array_elements(
    (a.gaps->'appearances') || (a.gaps->'statistics') || (a.gaps->'unverified_value_changes')
  ) k
  union all
  select a.fixture_id,k->>player.key,k->>'team_id',null
  from active a
  cross join lateral jsonb_array_elements(a.gaps->'identities') k
  cross join (values ('prior_player_id'),('incoming_player_id'),('incoming_embedded_player_id')) player(key)
  union all
  select a.fixture_id,k->>side.player_key,k->>side.team_key,k->>side.type_key
  from active a
  cross join lateral jsonb_array_elements(a.gaps->'statistic_identities') k
  cross join (values ('prior_player_id','prior_team_id','prior_type_id'),
                     ('incoming_player_id','incoming_team_id','incoming_type_id')) side(player_key,team_key,type_key)
)
select distinct fixture_id,player_id::bigint as player_id,team_id::bigint as team_id,type_id::integer as type_id
from coordinates
where player_id ~ '^[0-9]+$' and team_id ~ '^[0-9]+$'
  and (type_id is null or type_id ~ '^[0-9]+$');

revoke all on operations.fixture_player_continuity_unresolved_keys_v1 from public,anon,authenticated,service_role;
grant select on operations.fixture_player_continuity_unresolved_keys_v1
  to oddssearch_operations_reader,oddssearch_operations_check_runner;

-- Independently compare the exact published receipt with serving. The scope
-- matches the recent detail checks, while open incidents remain visible.
create or replace view operations.fixture_player_continuity_evidence_v1 as
with subjects as (
  select fixture_id from operations.fixture_player_continuity_incidents where resolved_at is null
  union
  select fixture_id from operations.fixture_player_continuity_receipts
  where published_at >= now() - interval '8 days'
)
select sub.fixture_id, i.first_seen_at as hold_since,
  exists (
    select 1 from jsonb_to_recordset(r.appearance_keys) e(player_id bigint, team_id bigint)
    where not exists (
      select 1 from public.fixture_players a
      where a.fixture_id = sub.fixture_id and a.player_id = e.player_id and a.team_id = e.team_id
    )
  ) as missing_appearance,
  exists (
    select 1
    from jsonb_to_recordset(r.statistic_keys) e(player_id bigint, team_id bigint, type_id integer, value numeric)
    left join lateral (
      select p.candidate_snapshot_id,p.value,p.provider_stat_id,p.provider_lineup_id
      from operations.fixture_player_partial_count_receipts p
      where (p.fixture_id,p.player_id,p.team_id,p.type_id,p.baseline_snapshot_id)=
            (sub.fixture_id,e.player_id,e.team_id,e.type_id,r.snapshot_id)
        and p.reversed_at is null
      order by p.candidate_snapshot_id desc
      limit 1
    ) partial on true
    where not exists (
      select 1 from public.fixture_player_statistics a
      where (a.fixture_id,a.player_id,a.team_id,a.type_id)=
            (sub.fixture_id,e.player_id,e.team_id,e.type_id)
        and a.value=coalesce(partial.value,e.value)
        and (
          partial.candidate_snapshot_id is null
          or (a.provider_snapshot_id=partial.candidate_snapshot_id and exists (
            select 1 from public.fixture_detail_snapshots s
            cross join lateral operations.fixture_provider_explicit_counts_v1(s.payload) fact
            where s.fixture_id=sub.fixture_id and s.id=partial.candidate_snapshot_id
              and (fact.player_id,fact.team_id,fact.type_id,fact.stat_id,fact.lineup_id,fact.value)=
                  (e.player_id::text,e.team_id::text,e.type_id::text,partial.provider_stat_id,partial.provider_lineup_id,partial.value)
          ))
        )
    )
  ) as missing_statistic,
  coalesce(jsonb_array_length(i.independent_count_corrections),0) as independent_correction_count
from subjects sub
left join operations.fixture_player_continuity_incidents i
  on i.fixture_id = sub.fixture_id and i.resolved_at is null
left join operations.fixture_player_continuity_receipts r on r.fixture_id = sub.fixture_id;
revoke all on operations.fixture_player_continuity_evidence_v1 from public, anon, authenticated, service_role;
grant select on operations.fixture_player_continuity_evidence_v1
  to oddssearch_operations_reader, oddssearch_operations_check_runner;

commit;
