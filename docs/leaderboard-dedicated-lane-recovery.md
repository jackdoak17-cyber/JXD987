# Dedicated leaderboard lane retained-quarantine recovery

This command acknowledges one completed dedicated-lane run whose wrapper failed after the worker
finished but before the final quarantine acknowledgement. It is not a general marker-deletion
tool and must not be used for an unknown or failed run.

The operator supplies the exact receipt and run IDs:

```text
scripts/vps/run_leaderboard_dedicated_lane.sh \
  --recover-completed RECEIPT_ID RUN_ID
```

The wrapper holds the protected worker lock and shared database-heavy lock for the complete
recovery. It refuses unless the marker is the exact private `worker_started` document, the release
matches, the database run completed every claim with zero failures, its resource window is closed,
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
