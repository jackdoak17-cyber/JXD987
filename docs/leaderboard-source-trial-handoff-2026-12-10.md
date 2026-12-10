# Draft: one-use leaderboard source trial handoff

**Status: review only. No production control has been changed.** The live
source release is `d8a8788635c1` (full host manifest SHA-1
`d8a8788635c1e42a1364993466d6bfe9e8dafe43`). The pinned baseline is
`92247c491a27`, and the old registered trial `73e504eecdd6` expired on
5 December. Its exact start and expiry were
`2026-12-05 18:58:40.423634+00` and `2026-12-05 22:58:40.423634+00` in the
22:08 UTC control-row read. The new source must retain the Fixtures revision fix. Repointing
the source cron to the old archive is not an acceptable rollback.

The ordinary approval still requires 20 genuine comparable samples and the
existing p95/resource guard. At 22:06 UTC on 10 December it had 9 samples.
This handoff is a separate 45-minute publication continuity trial. It leaves
the pinned baseline, sample requirements, resource ceilings, accepted data,
capture queue, publication cursors, and history untouched. It is one-use and
cannot be renewed by calling the handoff function again.
An observed league 564 publication during this window is **temporary customer
restoration**. It is not long-term source approval or launch readiness. The
worker stops admitting new runs at expiry unless the separate ordinary
20-sample and p95 gate has independently passed and the source baseline has
been approved through its existing guarded path. A publication already made
remains recorded, but new accepted changes can again outpace it.

## Preconditions and customer impact

League 564 is currently unservable because committed cursor 3211 exceeds
published cursor 3210; the omitted fixture is 19732598. Its accepted
correction was present by 18:08:31 UTC, and its last publication was
16:23:22 UTC. The six launch leagues have 35 unclaimed capture rows in the
last scoped read. The worker heartbeat remains 17:49:14 UTC. At 22:06 UTC
the current source was successful on `d8a8788635c1`, with no active worker
runs, reservations, queue claims, active publications, or generation leases.
The latest genuinely nonempty new-release success at 22:08 UTC was run
`31ebdfed-4880-4b0f-b7f7-552e2b53b654` (nine work units), finished
21:54:52 UTC. That evidence must be checked again at execution time.
The historical 90-minute deadline miss for fixture 19728929 remains a real
failure and must not be rewritten by this recovery.

Before handoff, a reviewer must verify the full host manifest hash in the
active immutable source archive, verify that the source cron still points to
that archive, and read the exact active worker artifact. A successful source
run with nonzero real work must have finished within 60 minutes; the latest
source run must be a successful `d8a8788635c1` run within 15 minutes. The
SQL function compares the exact old baseline/trial timestamps, exact source
identities and manifest, worker pin, control flags, and lease state under the
`pipeline_state` row lock. It rejects any second use.

## Reviewed execution sequence

1. Review the website migration and its rollback. Apply the migration alone;
   it installs private functions and audit storage but makes no control-row
   handoff. Verify the new functions and table exist and the prior trial and
   publication/capture counts are unchanged.
2. Build and deploy an immutable **worker-only** artifact with the updated
   admission checker, test its manifest and exact new worker SHA, and use the
   documented worker pin transition. Do not touch the source cron or the
   Fixtures release. Before the handoff, its ordinary preflight should still
   reject the unregistered source release. The worker also rechecks source
   registration and expiry under `pipeline_state FOR UPDATE` in the same
   transaction that opens its run; a rollback cannot slip between the earlier
   read-only preflight and the run insert.
3. Save a read-only receipt of the entire `pipeline_state` row, scoped queue
   and publication cursors, current source run, active host manifest, and
   zero open worker/lease counts. Invoke
   `leaderboard_shadow_v1.handoff_source_trial_once_v1` as `postgres` with
   the old baseline/trial identities and timestamps, new release/full
   manifest, exact worker SHA, and a specific operator note. Record its
   returned `handoff_id` and the audit row. This is the only control-plane
   write that registers the trial.
4. Let the **ordinary scheduled** worker cron run. Do not manually replay or
   edit queue rows. Read its completed worker run and the next ordinary
   Operations check. Require zero worker failures, closed resource windows,
   actual queue progress, and league 564 published cursor at least 3211
   with `serveable=true`. Compare published facts for fixture 19732598 with
   accepted source data. If the worker fails or publication does not advance,
   do not claim restoration; use the rollback sequence.
5. Before 45 minutes elapse, either achieve the ordinary long-term 20-sample
   and p95 approval through its existing function, or stop using this trial.
   The checker and database guard reject an expired emergency handoff. There
   is no silent extension. A failed source cycle remains a warning only for
   already accepted data while the 45-minute trial is active; all resource
   hard stops still apply.

The expected first readback is one or two normal cron/Operations cycles after
registration, typically minutes. Customer restoration has no guaranteed ETA:
the genuine nonzero source-run prerequisite may expire, and the ordinary
worker may fail or publication may remain behind.

## Rollback

Do not delete accepted data, queue rows, publication generations, or resource
accounting. Stop the worker cron only through the separately reviewed worker
cutover control if a bad run is observed; wait until every run/window,
reservation, capture claim, and generation lease closes. Invoke
`rollback_source_trial_handoff_v1(handoff_id, exact_worker_sha, note)`.
The function compare-and-swaps the exact registered trial timestamps and
restores only the old trial identity/timestamps. The immutable audit row
records the rollback. The old trial is expired and the source remains new,
so the worker will again reject admission; this is the safe failure state.
Restore the prior worker artifact/pin using the documented worker rollback
only after that function succeeds. The database rollback migration restores
the previous resource guard and removes the one-use functions, retaining
the audit table. Re-read the customer state and the next ordinary Operations
run; any continued lag or failure remains visible.

## Validation scope

The focused worker tests cover active trial, expired handoff, wrong release,
and worker failure post-check. The website repository has a disposable local
PostgreSQL harness covering wrong/stale/failed source, open worker/publication,
second handoff, expiry guard, control rollback, migration rollback, and
preservation of capture rows. SQL parses locally. The harness must pass on an
isolated database before applying the migration to production. This branch
does not claim that the database integration harness has run.
