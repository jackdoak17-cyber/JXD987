# Leaderboard recovery baseline — 4 December 2026

Read-only Production evidence captured at 06:32–06:34 UTC from Supabase project
`cxgnnelmgoagopngjosv`. This is an incident baseline, not a release verdict.

## Release and guard

- Remote JXD987 `main` and database `pipeline_state.release_sha` both report
  `c10449bb318e49ed1cc09aeaa987fc6e6d9d3454`. A read-only VPS check at
  06:41 UTC found the active worker cron on the corresponding immutable
  `JXD987-leaderboard-lane-c10449bb-release`. Its source cron uses the separate
  `JXD987-leaderboard-cutover-2bdbe78-release`. The crontab SHA-256 was
  `b4baefdc2582b2dbee0617dae40b66e6449afc726b9926dde4fa02ba894c884f`.
  The active release manifest passed all 61 file checks at 06:43 UTC.
  The VPS root filesystem had 4,769,476,608 free bytes at that read.
- `worker_enabled=true`, `capture_enabled=true`, `backfill_enabled=false`.
  The resource guard is paused for
  `source_ingestion_execution_evidence_missing_stale_or_undersampled`.
  Its last check was 3 December at 08:07:20 UTC.
- The latest importer success was 4 December at 06:24:38 UTC, on the expected
  release with 40 samples. This does not clear the retained leaderboard pause.
- Worker run `2741` started 3 December at 08:06:10 UTC and finished at
  08:07:20 UTC with zero claims and one failure on the source-evidence guard.
  Its recorded WAL was 9,747,376 bytes and database-window temporary space
  was 161,227,196 bytes. No worker run was open at the 4 December read.
- The VPS retains a root-owned mode-0600 `worker_started` marker for receipt
  `20261203T080608Z-afcae5816df8b0f9`. Its last acknowledged receipt is
  run `2740` at 08:04 UTC. The marker has not been removed.
- The earlier 28 November guard failure was completed run `2657` at 04:23–04:23
  UTC. It claimed and succeeded on 22 work units, recorded one failure with
  `rolling_temp_bytes_limit`, and used `database_window_fallback` accounting
  (97,296,177 temporary bytes). Its predecessor `2656` succeeded under
  `statement_exact` accounting. This is distinct from the current run `2741`
  source-evidence failure.

## Six current-season leagues

| League | Season | Published cursor | Committed cursor | Difference | Queued fixtures | Oldest queued at UTC |
| ---: | ---: | ---: | ---: | ---: | ---: | --- |
| 8 | 28083 | 2733 | 2888 | 155 | 40 | 3 Dec 19:38:23 |
| 9 | 27903 | 4851 | 5079 | 228 | 61 | 3 Dec 10:03:47 |
| 82 | 28321 | 2386 | 2472 | 86 | 49 | 3 Dec 10:03:47 |
| 301 | 28082 | 2622 | 2722 | 100 | 30 | 3 Dec 10:03:47 |
| 384 | 27895 | 3526 | 3646 | 120 | 44 | 3 Dec 10:03:47 |
| 564 | 27965 | 2875 | 2993 | 118 | 43 | 3 Dec 10:03:47 |

The total six-league queue is 267 fixtures. Cursor differences are event
counts, not counts of incorrect rankings or material changes.

A fresh read at 09:02 UTC using the new per-league Operations query returned
queue depths 47, 71, 54, 35, 54, and 53 respectively (314 summed league
memberships). All six current player freshness probes still reported
`serveable=false`; the reported omitted counts were 40, 60, 29, 29, 34, and
30. This confirms the backlog is growing while the worker remains fenced;
neither queue count nor omitted count proves stat-level materiality.

A read-only Premier League Goals probe later on 4 December inspected all 40
omitted fixtures. Thirty current canonical source hashes matched the active
published facts. Ten differed or had no published facts. Of those ten, nine
had identical per-player Goals values and identical player, team, position,
minutes, venue, kickoff, and displayed metadata projections; one newly
accepted fixture had 31 source players and no published facts. Thus the
current generic freshness gate reports 40 omissions for this query although
only one fixture in the inspected set changes that Goals projection. This
probe is query-specific evidence, not a proof for other statistics, windows,
roles, or teams.

The isolated website candidate now adds a v4 player freshness RPC that
compares only the requested statistic, any ratio denominator, player and
display metadata, and the published gameweek window. It retains the v3
cohort/incident checks. The Milestone 3 database harness passed its
stat-change, denominator-change, no-op, Last-1 and incomplete-Last-5 cases;
the website contract suite passed 22 cases and TypeScript and lint passed.
This has not been applied to Production. The team ranking reader uses
verified canonical source directly,
so it has no shadow publication dependency.

A later read-only Production benchmark at about 09:32 UTC used the v4
set-based projection query for Goals over all six leagues, without installing
the function. The generic v3 probe returned 224 omitted fixtures in 138 ms;
the complete set-based comparison took approximately 1.1 seconds on a warm
read. It found material Goals projections in 1/40 Premier League fixtures,
3/60 La Liga fixtures, and 0/29, 0/29, 0/34, 0/32 in the other four leagues.
An independent read-only canonical-snapshot oracle then inspected all 224
fixtures and returned exactly the same per-league material-change counts.
The earlier per-fixture snapshot design took 6.7 seconds for the same
candidate set and is no longer used by v4. These measurements do not prove
the uninstalled v4 function's end-to-end latency or every statistic/window;
that remains a release gate.

The isolated worker candidate now reserves 25 of 50 fixture slots for
generation jobs, limits each launch-league cohort to five jobs per run, and
selects one pending cohort from each league before a second cohort from one
league. The worker pipeline suite passed 65 cases with one skip. Actual
backlog-drain and no-starvation evidence still requires a finite production
run and subsequent observation.
The wrapper's next scheduled tick can also acknowledge a retained marker
created before any database run was admitted, but only after a read-only
database check finds no run since the receipt and no open work. It writes a
`no_run_admitted` receipt and preserves the previous successful `last-run`.
Completed-run recovery still requires its stronger green resource evidence.

## Storage

- The last guard measurement reported 2,621,628,416 bytes in the leaderboard
  schema against a 3 GiB stop. This measurement predates the current read.
- Production's active `enforce_resource_guard(boolean)` uses a 24-hour rolling
  resource ledger and a `record_hourly_resource_delta` trigger. The migration
  ledger records `20261121231124_leaderboard_rolling_resource_policy_20261121`,
  but the website main checkout inspected on 4 December did not contain that
  migration file. The exact 26,971-byte historical SQL was recovered from the
  local policy candidate and matched the database ledger's MD5
  `f26a1fa2e6bcfaebccb2e2d26faa8a81`; it is now restored in the website
  worktree under the recorded version. Any new guard migration must preserve
  the live rolling definition and fail if its ledger or trigger is absent.
  The historical seed contains 9 November state pins, so replay on an empty
  database requires a purpose-built fixture or a Production-derived branch.
- The last accepted Supabase platform disk sample reported 85,797,675,008
  available bytes against a 21,474,836,480-byte minimum. It was observed on
  3 December at 08:04 UTC and is stale now; a new platform sample is required
  before any worker admission. The VPS root filesystem is a separate volume.
- Current relation sizes: published player appearance facts 1,576 MB; pending
  player appearance facts 808 MB; fixture change events 22 MB; generation
  jobs 12 MB; capture queue 5,704 kB. These are relation sizes including
  indexes, not a retention decision.
- A 4 December read found 855,358 staging fact rows in 614 published
  generations and 148,644 rows in 55 superseded generations. Of these,
  811,359 published rows are older than seven days and 42,366 superseded rows
  are older than 30 days. No active-generation staging rows appeared in that
  grouped result. Deleting old rows would stop their reuse from growing the
  table, but physical relation size would require a separate reclamation step.
  The live crontab offers 48 dedicated-lane slots per hour, although shared
  locks and the three-minute run ceiling reduce the number that can start.
  The isolated worker now attempts a verified, bounded 2,000-row published
  staging prune per successful run. At 20 successful runs per hour this is
  40,000 rows/hour, above the rough 5,000 rows/hour aging into retention;
  the present 811,359 eligible rows would take about 23 hours to remove
  while new rows age into the seven-day retention window at that rate.
  The SQL allows at most 5,000 per call for supervised tuning after a
  measured finite trial. It now selects verified generations before
  its 20-generation bound, so one corrupt old generation cannot block all
  later eligible ones. A measured finite trial must establish actual delete
  latency, WAL and sustained drain; physical bytes may not fall immediately.

## Required before recovery

Verify current Supabase platform disk evidence; establish safe
storage headroom and pending-fact retention; and test the coordinated guard
change on an isolated candidate. Do not delete the marker or resume the guard
from this database snapshot alone.

The VPS root filesystem has 4.77 GB free out of 50.88 GB (91% used). The
guard's 20 GiB disk minimum concerns the Supabase database volume, which is
collected separately by Operations; VPS free space is a deployment/logging
headroom concern. The largest VPS paths are `/opt/odds-sync` (35.10 GB) and
`/var/log` (3.02 GB), including 2.55 GB of journal files. These are inventory
figures only; no release or log files were deleted.
