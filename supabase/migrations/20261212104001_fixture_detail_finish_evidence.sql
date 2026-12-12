-- Current trusted fixture-core finish revision, observed by the serving DB.
-- This is a scheduling signal, not an official finish time or historical SLA row.
set lock_timeout = '3s';
set statement_timeout = '20s';

alter table public.fixtures
  add column if not exists detail_finish_evidence_at timestamptz;

create or replace function public.stamp_fixture_detail_finish_evidence()
returns trigger
language plpgsql
set search_path = ''
as $$
declare
  v_finished boolean;
  v_changed boolean;
begin
  v_finished := new.home_score is not null and new.away_score is not null
    and upper(coalesce(nullif(btrim(new.status_code), ''), nullif(btrim(new.status), ''), ''))
        in ('FT','AET','FT_PEN','FT-PEN','FTP','AFTER_PENALTIES','FINISHED','ENDED')
    and upper(coalesce(nullif(btrim(new.status), ''), 'FT'))
        in ('FT','AET','FT_PEN','FT-PEN','FTP','AFTER_PENALTIES','FINISHED','ENDED')
    and upper(coalesce(nullif(btrim(new.status_code), ''), 'FT'))
        in ('FT','AET','FT_PEN','FT-PEN','FTP','AFTER_PENALTIES','FINISHED','ENDED');

  if tg_op = 'INSERT' then
    if v_finished then
      new.detail_finish_evidence_at := clock_timestamp();
    end if;
  else
    v_changed := old.status is distinct from new.status
      or old.status_code is distinct from new.status_code
      or old.home_score is distinct from new.home_score
      or old.away_score is distinct from new.away_score;
    if not v_finished then
      new.detail_finish_evidence_at := null;
    elsif v_changed then
      new.detail_finish_evidence_at := clock_timestamp();
    end if;
  end if;
  return new;
end;
$$;

revoke all on function public.stamp_fixture_detail_finish_evidence() from public;
drop trigger if exists fixture_detail_finish_evidence on public.fixtures;
create trigger fixture_detail_finish_evidence
  before insert or update of status, status_code, home_score, away_score
  on public.fixtures
  for each row execute function public.stamp_fixture_detail_finish_evidence();

comment on column public.fixtures.detail_finish_evidence_at is
  'First serving-DB observation of the current uncontradicted finished status/score revision; null for non-final core. Not the official finish time.';

reset lock_timeout;
reset statement_timeout;
