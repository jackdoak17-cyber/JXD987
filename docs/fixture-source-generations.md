# Complete fixture source generations

The source import and the delivery publisher have separate outcomes. A source
generation is recorded only after complete provider retrieval, complete core
export and an exact PostgreSQL read-back. A later publication failure does not
erase that verified source observation or turn the wrapper's failure into a
source failure.

## Durable evidence

Apply the Operations migration
`20261208133000_fixture_source_generation_evidence.sql` before this runtime.
It adds an object-valued `operations.pipeline_job_runs.evidence` JSONB field.
This repository does not redefine that schema or broaden any role grants.

The source-only success records use `run_p3_fixture_core_source` and
`run_fixture_core_fallback_source`. The existing wrapper job IDs still report
the complete wrapper's actual outcome. Evidence is an object with `version: 1`
and `fixture_source_generation`:

| Field | Meaning |
| --- | --- |
| `version`, `source_contract_version` | Both 1 for this protocol |
| `generation_id`, `source_kind`, `runtime_release` | Exact observation and writer identity |
| `started_at`, `completed_at` | Provider retrieval start and completed export/read-back time |
| `requested_start`, `requested_end`, `time_basis` | UTC calendar bounds; end is exclusive |
| `leagues` | Exact requested league IDs |
| `source_rows`, `content_sha256` | Canonical persisted core rows, not update timestamps |
| `identity_sha256` | Immutable membership, league/season, kickoff and participant IDs |
| `scopes` | Dense league × UTC date objects with `league_id`, `fixture_date`, `rows`, including verified zeros |
| `provider` | `complete`, `fixture_rows`, `collection_count`, `page_count` |
| `export` | `complete`, `rows`, `readback_rows` for exactly the provider's IDs |
| `retained_suppressed_fixture_ids` | Previously persisted rows absent from this response that have explicit hidden status |

The hash includes fixture ID, league/season, kickoff, status/code, participant
IDs, full-time and half-time scores. Times are normalized to UTC. Input order
and update-only timestamps do not alter the hash. A kickoff, identity, status
or score change does. The source-only exporter still applies the existing
postponed/recovering-result score protection, and read-back validates that
declared transformation.

The provider's explicit fixture-ID manifest drives source-only export. The old
rolling selector omitted unscored NS records after kickoff; it cannot establish
complete source coverage. This path exports those observed records and permits
the schedule classifier to continue quarantining unresolved identities locally.
It does not fabricate scores or mark an unresolved fixture as played.

An unexpected fixture missing from the completed provider response, a missing
export row, partial pagination, repeated pages, a malformed collection or an
unexplained target mismatch refuses certification. Empty data requires explicit
terminal pagination metadata too. Supplied current-page numbers must match the
request and next-page numbers/URLs must advance exactly one page; contradictory
terminal markers, changing totals, and incomplete supplied totals refuse proof.
SportMonks v3's current-page `count` is checked against that page's data; overall
row/page totals are checked only if provided, since v3 does not guarantee them.
See the [provider pagination contract](https://docs.sportmonks.com/v3/tutorials-and-guides/tutorials/introduction/pagination).
Explicitly hidden old rows
remain accounted for. No source deletion or broad pruning is performed.

## One scope for primary and fallback

Both paths load `scripts/fixture_core_contract.py`. With the current contract,
source retrieval covers 44 days forward (max(identity30, delivery43) + buffer1)
and three days backward (history2 + buffer1). SportMonks's inclusive end date is
converted to an exclusive end in evidence. The backward buffer also covers the
previous UTC date's 23:00 hour at a London midnight during BST.

The identity comparison horizon remains 30 days and paid odds remain 14 days.
This increases the primary fixture/metadata scope from its inconsistent 31-day
forward value to the existing fallback's 44-day value. It does not request more
paid odds markets, squads or sidelined records. Actual provider page counts are
recorded so existing quota/headroom can be checked during deployment; no new
service or subscription is introduced.

Evidence reads are bounded by 62 dates, 64 leagues, 20,000 fixtures and eight
recent generation candidates. Provider pagination is bounded at 400 pages.
Source certification must finish within one hour of retrieval start. SQL
read-back uses a 20-second statement timeout and five-second lock timeout.

## Publication and recovery

Before guarded skip, no-op renewal or a new build, the publisher selects the
newest compatible complete primary/fallback generation. It checks age against
the unchanged 540-minute source bound, converts London publication dates to
instants, verifies complete coverage, and recomputes the exact source hash and
dense scope counts in the same repeatable-read snapshot used to select the candidate schedule and
history.

A status/score change can use a transactionally verified successor described
below; an unaccounted raw change cannot borrow the previous timestamp. The
fallback inspector requests source recovery for missing, stale, incompatible
or changed source evidence. A database connection/query failure fails the
inspector rather than triggering unnecessary provider work. Complete fallback
source evidence can be used even when the primary wrapper failed publication.
An incompatible newer fallback cannot hide a compatible primary generation.

The hourly publisher can recover an exact source hash mismatch with one
invocation of the installed fixture-core wrapper configured by
`FIXTURE_DELIVERY_RECOVERY_CORE_WRAPPER`. It preserves the original failed
publisher receipt and the recovery job records its own source generation and
publication. Existing certification admission and core writer locks govern
the attempt. Other publisher failures stay visible and do not trigger a
provider refresh. The recovery uses the ordinary fixture/metadata scope and
never calls the paid odds feed. Run the hourly publisher early enough in the
quarter-hour to leave the fixture-core minimum writer lease. The VPS cutover
uses minute :07 and retains the existing settlement reservation and minimum
lease. A busy certification lane or a short writer lease defers recovery.

Run the same guarded publisher between hourly passes with
`--on-source-revision`. This mode uses the durable revision receipt and the
published source watermark to look for pending status or displayed score changes. It has no local
queue to lose at restart. The writer stores the old and new status fields in
the same transaction as the revision. Receipts from earlier writers without
those fields are treated conservatively as potentially material. A verified
complete generation that publishes its own changes also advances the
watermark. Half-time-only corrections with explicit classification stay on the
existing cadence. Live score changes on fixture cards use the same guarded path
as status changes.

When a material revision is waiting, skip only the recent-release throttle.
All source lineage, schedule continuity and atomic release checks still apply.
The next pass retries after contention or a failed publication. Only the
hourly entry point performs the pinned full source-drift recovery. Both
entry points share a host lock for evidence files and the existing PostgreSQL
publication lock. The existing expected-revision check prevents a concurrent
dirty mark being cleared by an older publication.

The release's existing `last_source_freshness_evidence` holds the selected
generation reference, bounds, original hash, job ID and verification time. It
also has `identity_sha256`, `current_content_sha256` and `source_revision`.
`source_revision` is null for the original snapshot, otherwise it contains the
exact `revision_id`, `recorded_at` and `content_sha256` used by this publication.
With no revision, current and original content hashes must match. Original
publication pins, quote TTLs and the schedule-quality classification contract
are unchanged. A plain inline timestamp or old wrapper success cannot authorize
a scoped new publication.

## Settlement does not renew source completeness

The normal settlement and accepted-detail workers can update status and full/
half-time scores between complete retrievals. Rejecting every such update would
force unnecessary 44-day retrievals and prevent normal hourly publication.
These writers therefore certify only an exact status/score successor, retaining
the full retrieval's original `completed_at` and maximum-age deadline.

The shared transaction advisory lock `fixture_core_source_revision_v1` is
acquired before fixture or exclusion row locks. Core export, quarantine result
recovery, provider-postponement writes, complete source certification and source
pruning all use that order. Publication takes a shared fence for its repeatable-
read transaction. Read-only inspection/assessment relies on its consistent
snapshot and does not acquire that fence. Revision evidence and the associated
core changes commit or roll back together.
Fence acquisition uses the smaller of five seconds and any existing positive
caller lock timeout. It restores the exact caller setting after acquisition;
failed acquisition retains the original SQLSTATE and is rolled back by the
caller. Shared publisher and exclusive writer contention are tested with both
a tighter 40ms budget and the otherwise unlimited database default.

Before a sanctioned mutation, the writer validates an eligible complete source
or its latest revision against the exact current snapshot. After all batches in
that transaction, it checks unchanged membership/identity and every changed
tuple against the explicitly expected core writes. It records a separate
`run_fixture_core_source_revision` audit job with
`evidence.fixture_source_revision`:

| Field | Meaning |
| --- | --- |
| `version`, `revision_id`, `sequence` | Version 1, UUID and positive sequence allocated under the writer fence |
| `generation_id`, `source_completed_at`, `source_content_sha256` | Unchanged complete-source origin |
| `parent_revision_id`, `parent_content_sha256` | Exact predecessor; parent is null only at sequence 1 |
| `content_sha256`, `identity_sha256` | Successor full hash and unchanged identity hash |
| `writer` | `fixture_core_export`, `fixture_quarantine_recovery` or `fixture_provider_postponement` |
| `recorded_at`, `changed_rows` | Audit timestamp and complete changed normalized core tuples |

The audit job's `finished_at` is the same timestamp as `recorded_at`; its zero
duration represents the certification event, not the worker's runtime. Audit
IDs in production are UUIDs. Latest-revision selection uses the explicit
sequence, followed by timestamps and UUID only as tie-breakers; UUID ordering
never establishes chronology. The publisher checks the latest revision for
the selected generation and refuses a mismatch rather than looking backwards
for an older matching revision. Ops verifies the exact release-referenced
revision, since a later settlement can legitimately follow publication.

If no eligible predecessor exists, or kickoff/participants/membership changed,
the legitimate raw write still commits but gets no successor certificate. A
new complete retrieval is then required. An unaccounted concurrent mutation
detected during certification aborts the revision transaction. Partial writes,
detail parity timestamps and revision timestamps never renew source freshness.

Reads are cached per distinct scope across the eight source candidates and
limited to 20,000 total rows per phase. Hashing occurs once before and once
after each transaction's full batch, not for each fixture. An isolated local
PostgreSQL 17 replay of 2,000 updates in four batches within a 2,003-row scope
used two snapshot reads and completed in 0.304 seconds. This is local timing,
not a production performance guarantee.

## Deployment and rollback

1. Apply the additive Operations evidence migration and verify existing writer
   permissions. Deploy compatible monitoring/readers.
2. Deploy the same reviewed runtime files and manifest to primary, hourly and
   fallback paths. The first B publication requires a newly certified generation;
   there is intentionally no legacy timestamp fallback.
3. Run a complete source retrieval/export, a read-only source inspection and
   schedule assessment, then a publication. Inspect the selected generation ID,
   source/quarantine conservation, pin, actual customer API and supported scope.
4. Verify a subsequent normal source/publisher cycle. Record actual provider
   pages, durations and remaining quota from the existing runners.

If B must be rolled back, retain the additive JSONB field and its historical
evidence. Roll back the runtime as a coherent set with its matching manifest;
do not combine new generation-required publishers with old source-only writers.
Do not extend an expired release or remove a database integrity constraint.

## Local evidence

`tests/test_fixture_source_generation.py` exercises complete/partial pagination,
unverified exports, exact read-back, dense zeros, source hash drift and BST bounds.
`tests/test_fixture_schedule_quality_postgres.py` additionally runs the real
SQLite core exporter into isolated PostgreSQL, commits source evidence, publishes
the incident fixture's safe subset, verifies rollback/audit durability and tests
primary/fallback selection, raw drift and refusal of legacy timestamps. It also
runs the actual SQLite settlement exporter, verifies unchanged source expiry,
audits/rolls back mutations atomically, detects an outside writer, serializes
concurrent sanctioned writers and proves UUID order cannot choose an old
revision. The postponed lifecycle replay also supports an explicitly requested
disposable loopback cluster for executors without Unix sockets.

Use the disposable runner documented in `fixture-schedule-quality.md`. These
tests are local verification; production deployment and scheduled continuity
must be recorded separately by the release coordinator.
