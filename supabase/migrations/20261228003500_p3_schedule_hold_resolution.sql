-- Preserve append-only history. A certified hold resolves team identity
-- without claiming that a price was fetched or the kickoff was confirmed.
set local lock_timeout = '2s';
alter table public.fixture_odds_identity_observations
  drop constraint fixture_odds_identity_observations_check,
  add constraint fixture_odds_identity_observations_check check (
    (state in ('conflict', 'retry') and provider_event_id is not null
      and provider_starting_at is not null and next_retry_at is not null
      and resolution_reason is null)
    or (state = 'resolved' and next_retry_at is null and (
      resolution_reason in ('matched_fresh_quote', 'matched_no_price', 'official_final_no_odds')
      or (resolution_reason = 'schedule_unconfirmed' and provider_event_id is not null
          and provider_starting_at is not null)
    ))
  );
