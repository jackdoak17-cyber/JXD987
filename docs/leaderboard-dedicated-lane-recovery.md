# Dedicated leaderboard lane retained-quarantine recovery

This command acknowledges one completed dedicated-lane run whose wrapper failed after the worker
finished but before the final quarantine acknowledgement. It also accepts the exact
source-evidence guard failure observed on 3 December 2026 when every claimed item was
acknowledged and later database and host checks are green. It is not a general marker-deletion
tool and must not be used for an unknown or incomplete run.

The operator supplies the exact receipt and run IDs:

```text
scripts/vps/run_leaderboard_dedicated_lane.sh \
  --recover-completed RECEIPT_ID RUN_ID
```

On a later ordinary scheduled start, the wrapper also attempts automatic
recovery. It reads the retained private marker, discovers exactly one durable
run in the receipt's 30-second start window, and applies the same database,
fresh disk-evidence, release, resource, receipt, and file-identity checks.
Success acknowledges that completed run and ends the slot; the following cron
slot may do new work. Missing or ambiguous runs and any non-green guard remain
fenced for an operator. No marker is removed on an uncertain commit.

The wrapper holds the protected worker lock and shared database-heavy lock for the complete
recovery. It refuses unless the marker is an exact private `worker_started` or
`worker_completed` document, the release
matches, the database run completed every claim with zero failures or one of the two explicitly
reviewed guard failures, its resource window is closed,
no worker or reservation remains open, and a later database interval and fresh host interval are
green.

The helper atomically writes and fsyncs the recovered receipt and `last-run.json`. Marker removal
is the final acknowledgement. A crash before that removal leaves the fence in place; rerunning the
same exact command safely replaces the same durable evidence and completes the acknowledgement.
Changed identities, ambiguous work, non-green evidence, untrusted files and a replaced marker all
fail closed.

Production use additionally requires the reviewed immutable runtime release and protected cron
transition. Do not copy this helper into the current immutable directory or remove the marker by
hand.
