# Dedicated leaderboard lane retained-quarantine recovery

This command acknowledges one completed dedicated-lane run whose wrapper failed after the worker
finished but before the final quarantine acknowledgement. It also accepts the exact
source-evidence guard failure observed on 3 December 2026 when every claimed item was
acknowledged and later database and host checks are green. It is not a general marker-deletion
tool and must not be used for an unknown or incomplete run.

## 13 December guard-lock case

Run `8353` and private receipt `20261213T175906Z-2cf0d9a6bffc5ecc` are a
separate reviewed case. The worker closed at 18:00:42 UTC after acknowledging
all 26 claims, but its final resource-guard call timed out on
`pipeline_state FOR UPDATE`. Its conservative `database_window_fallback`
record has 116,107,552 WAL bytes and 124,410,412 temp bytes, below the
unchanged recovery caps. Generation `1000995` remains processing with one
succeeded job and six pending; recovery allows ordinary ticks to finish it.
The historical failure and quarantine receipt remain part of the record.

The exceptional path accepts only that exact resource-guard lock-timeout
signature, a unique receipt/run/release binding, one failed check after every
claim succeeded, a closed window, persisted nonnegative WAL and temp
measurements below the usual recovery caps, zero open runs/windows/reservations,
and a green database guard checked *after* the failed run. The 18:00:39 guard
check predates the 18:00:42 failure, so it alone is insufficient. The existing
fresh host evidence and protected locks are still required. An unknown
failure, missing measurement, or stale guard keeps the marker in place.

After the reviewed worker runtime is pinned, let the existing scheduled
auto-recovery create its durable receipt and remove the marker last. If the
cutover or recovery check fails, restore the exact prior worker cron line
through the protected transition, keep the quarantine and old runtime, and
investigate the saved reason. Do not delete the marker or repeat claims.

The operator supplies the exact receipt and run IDs:

```text
scripts/vps/run_leaderboard_dedicated_lane.sh \
  --recover-completed RECEIPT_ID RUN_ID
```

On a later ordinary scheduled start, the wrapper also attempts automatic
recovery. It reads the retained private marker and queries every database run
started after the receipt timestamp. Exactly one reviewed run in the receipt's
30-second start window receives the same database, fresh disk-evidence,
release, resource, receipt, and file-identity checks. If there is no run at
all and no open work or resource reservation, a `worker_started` marker can
instead receive a durable `no_run_admitted` receipt. This path leaves the
previous `last-run.json` intact and ends the slot. The following cron slot may
retry admission. The API project reference must match the database connection,
and the database name, role, and network identity must match the reviewed lane.
Multiple runs, a `worker_completed` marker without its run,
or any uncertain database state remain fenced. No marker is removed on an
uncertain commit.

The wrapper holds the protected worker lock and shared database-heavy lock for the complete
recovery. It refuses unless the marker is an exact private `worker_started` or
`worker_completed` document, the release
matches, the database run completed every claim with zero failures or one of the explicitly
reviewed guard failures, its resource window is closed,
no worker or reservation remains open, and a later database interval and fresh host interval are
green.

The helper atomically writes and fsyncs the recovered receipt and `last-run.json`. Marker removal
is the final acknowledgement. A crash before that removal leaves the fence in place; rerunning the
same exact command safely replaces the same durable evidence and completes the acknowledgement.
Changed identities, ambiguous work, non-green evidence, untrusted files and a replaced marker all
fail closed.

## Ordinary admission after brief pooled transactions

The ordinary wrapper retains the first timestamped admission denial. Only an
exact `idle_in_transaction` or `lock_waiters` preflight reason permits one
four-second wait while holding the worker lock. It then starts a fresh checker
process and database connection and repeats the complete preflight, including
disk evidence, source release/freshness, resource guard, role, leases and
database activity. A second rejection is logged with phase `recheck` and the
slot ends without creating a worker receipt. Every other first reason ends
immediately. The shared database-heavy lock is acquired only after a green
preflight, and the existing worker run caps remain authoritative. This rule
does not recover a quarantined run or repeat a provider request.

Production use additionally requires the reviewed immutable runtime release and protected cron
transition. Do not copy this helper into the current immutable directory or remove the marker by
hand.
