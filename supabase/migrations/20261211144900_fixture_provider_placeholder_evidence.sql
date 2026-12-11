begin;

alter table public.fixtures
  add column provider_placeholder boolean,
  add column provider_participant_placeholder boolean,
  add column provider_observed_at timestamptz;

grant select (provider_placeholder, provider_participant_placeholder, provider_observed_at)
  on public.fixtures to oddssearch_operations_reader;

commit;
