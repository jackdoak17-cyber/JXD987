# Moneyline shadow diagnostics

This tool compares immutable snapshots. It does not query a provider, write to
Supabase, replace `validate_moneyline_coverage.py`, or change an Operations
result. Run it only with independently captured inputs:

```sh
python scripts/moneyline_shadow_diagnostics.py \
  --fixture-source fixture-source.json \
  --customer-schedule customer-schedule.json \
  --coverage-report moneyline-coverage.json \
  --stored-moneyline stored-moneyline.json \
  --canonical-provider-report /var/lib/odds-sync/p3-staging/p3-report.json \
  --raw-observations independently-decoded-raw-odds.json \
  --out-json moneyline-shadow.json
```

The raw observations argument can be omitted. In that case an absent price is
`unknown_offer_evidence`, even if a P3 summary claims no supported bookmaker.
The canonical report's absence or staleness is a separate diagnostic alert;
neither condition changes the existing coverage verdict.

## Snapshot contract

- `fixture-source.json`: `generated_at`, `complete: true`, `commitments` with
  `league_ids` and `bookmakers`, and `fixtures`. Each fixture has `fixture_id`,
  `league_id`, `starting_at`, `status`, home and away scores, and the provider
  placeholder flags and observation time. This must come from audited provider fixture evidence, not
  the published customer schedule.
- `customer-schedule.json`: `generated_at`, `complete: true`, `fixture_ids`.
  It must identify the exact published schedule release. The comparison checks
  both source-only and schedule-only fixtures.
- `stored-moneyline.json`: `generated_at`, `complete: true`, `fixtures` with
  `fixture_id` and boolean `has_home`, `has_draw`, `has_away`. Produce it using
  a read-only query over the exact supported markets and price bounds. It must
  include every eligible source fixture, including those with no outcomes.
- `coverage-report`: existing validator JSON, retained unchanged as the
  historical gate verdict. A disagreement with the stored snapshot is shown.
- `independently-decoded-raw-odds.json`: `observations` with fixture and league
  IDs, observation time, `source_kind: independently_decoded_raw_response`,
  digest of the captured raw response, matched event ID and event start time,
  independently verified event identity, HTTP 200 and `full_snapshot` response
  scope, `event_ids_requested`, `bookmakers_requested`, optional
  `markets_requested`, `response_complete`, `event_present`, and
  `bookmakers_payload_kind: object`. Decoded `offers` contain bookmaker, side,
  and decimal price. The provider only lists bookmakers that priced an event;
  it does not acknowledge every requested bookmaker separately. Never invent
  a `bookmakers_responded` list from missing keys. The
  collector must verify the digest and response envelope before producing this
  file. This script checks the contract fields, not the provider's signature.
  See the provider's [market response description](https://odds-api.io/markets).

The missing producer dependency is an immutable raw response capture plus a
separate decoder and an audited fixture-source snapshot with explicit scope
completeness. The current P3 `moneyline_coverage` summary is useful context,
but it cannot meet that independent raw evidence contract. Until those inputs
exist, no-offer remains unknown in shadow output. A verified full event
snapshot with no supported ML offer is only `scoped_no_offer_observed` for its
requested bookmaker, event, market, and observation window. An omitted event,
partial batch, failed request, delta response, or absent response envelope is
unknown. A complete three-way offer
with incomplete stored odds is `offered_but_missing`; a partial offer is
`partial_offer_unknown` and cannot certify a complete moneyline obligation.

The current client returns decoded JSON and discards HTTP status, headers, and
the raw response bytes. Its optional debug odds output contains bookmaker
payloads but not the request/response envelope. A safe producer follow-up
would capture only already-budgeted `/odds/multi` full snapshots needed for
missing fixtures and a small positive-control sample. Keep the raw artifact
private on the VPS, strip the API key and URL query from metadata, use mode
0600, cap bytes and age, and mark truncated or evicted evidence unknown. The
provider's [terms](https://odds-api.io/terms) prohibit redistribution, so raw evidence must not enter the
repository, PR, public report, or customer API. The exact cap and retention
job need review with the P3 owner before any producer patch or installation.

## Incident replay and rollout

The 12 December 08:30 validator's 20 missing fixtures are: league 14
`19727555`; league 208 `19725985`; league 944 `19778819`, `19778821`,
`19778830`, `19778832`, `19778836`; league 968 `19719161`, `19719163`, and
`19719201` through `19719210`; league 779 placeholder `19914176`.
`tests/test_moneyline_shadow_diagnostics.py` replays these distinct IDs as
19 unknown offer states and one fresh placeholder when the canonical report
and independent raw observations are absent. It also tests a verified complete
no-offer response, a three-way offer dropped before storage, partial/stale
evidence, an omitted customer schedule fixture, and a complete stored price.
These tests use controlled snapshots; they do not claim a direct provider
observation at 08:30. The retained 05:26 report is
`/var/lib/odds-sync/p3-staging/p3-report.json.failed-1797053194001264055-1805204`.

## Ordinary-cycle audit procedure

1. Wait for an ordinary scheduled P3 attempt and its following Operations run.
   Record both run IDs, finish times, installed release IDs, the seven-day UTC
   window, and the exact supported league and bookmaker configuration. Do not
   start a provider fetch or re-run P3 for this audit.
2. In a private local audit directory, copy the existing validator JSON if
   retained. Export the audited provider fixture generation and the published
   schedule release independently. Set `complete: true` only after each source
   proves its full declared scope; missing pages or releases remain incomplete.
   Take the stored moneyline snapshot with a read-only query that includes
   zero-outcome fixtures. Keep snapshot times close enough to compare the same
   fixture window and record them in the audit receipt.
3. Include `--raw-observations` only when the separate decoder has verified
   the full scoped response envelope and digest. Never substitute the P3
   `moneyline_coverage` summary, `.failed` report, or debug bookmaker payload
   for this input. If the raw capture or fixture manifest is unavailable, log
   the missing input and retain `unknown` findings; do not certify no-offer.
4. Run the command above against those private snapshots. Keep the output JSON
   with the ordinary run IDs and inspect `diagnostic_alerts`, every fixture
   state, `schedule_omission`, and `validator_disagreement`. Check a complete
   stored-price control and each missing fixture, including the 20-ID replay
   when it remains in the window. Compare the shadow findings with the saved
   Operations result, without changing its verdict or severity.
5. Retain only the approved redacted audit receipt. Keep raw provider data off
   GitHub and customer APIs, and remove it under the agreed private retention
   limit. The output is a diagnostic until the P3 owner supplies and verifies
   the producer contract described above.

First deploy this as a manual diagnostic only. Once the raw capture and fixture
manifest are available, compare shadow output with several ordinary scheduled
runs and retain full JSON evidence. Keep the existing moneyline failure gate
unchanged until verified offered-price loss, unknown evidence, and no-offer
cases all agree with independent source inspection. Remove the optional shadow
tool from the release to roll back; the current validator remains in place.
