# First completed-match detail acquisition, 12 December 2026

## Observed incident

All times UTC. Fixture 19735084 finished at 21:24:26 on 11 December. Its
retained provider-detail snapshots were still NS at 18:24 and 18:53, first
half at 19:52, and second half at 21:07. The first retained FT snapshot was
not fetched until 00:22 on 12 December; it was accepted at 00:39 and its
leaderboard generation published at 00:41. The 90-minute source deadline was
22:54. Fixture 19732589 finished at 21:54:15, had a second-half detail read
at 21:53, first FT fetch at 23:07, acceptance at 23:25, and publication at
23:26. Its source deadline was 23:24.

The ordinary stats reconciliation worker uses 15, 30, 60, then 180 minute
pending retry backoffs. The four retained pre-FT reads of 19735084 and the
21:07-to-00:22 gap fit the fourth, 180-minute backoff followed by the next
live-safe source window. The three pre-FT reads of 19732589 fit the earlier
60-minute backoff. The exact historical `next_attempt_at` values and the
provider's first FT availability were not retained, so these are strong
scheduling inferences, not claims that SportMonks had FT earlier. The fixture
core's first FT observation time is also not retained.

## Bounded change

When the target fixture core already says finished but the last detail read
still says unfinished, one of the existing ordinary batch slots may retry a
launch fixture once 30 minutes have passed since its last detail attempt,
even if an earlier in-play backoff extends further. The override applies only
to the six launch leagues, the first four hours after kickoff, pending rows
without an accepted snapshot, and a future scheduled attempt. It keeps the
existing 20-fixture/two-cohort batch cap, shared writer lease and source
quality confirmation. The short due-only lane is unchanged. If the provider
still says in play, the fixture stays pending and cannot publish as FT.

This removes the specific 60/180-minute scheduling blind spot after target
core FT. It cannot make the provider supply finished detail earlier, and
other higher-priority verified finishes may still use the bounded live slots.

## Replay and acceptance

A read-only SQL replay of the gate admitted both original fixture timelines
*conditional on target core FT by 22:15 and 22:30 respectively*. It rejected
an in-play target, an already accepted detail, an out-of-scope league, an
attempt less than 30 minutes old, and a fixture past four hours from kickoff
(7/7 cases). The generated candidate SQL parsed under PostgreSQL `EXPLAIN`.
Focused source/selection tests passed. No provider request or writer run was
triggered by the replay.

Before release, confirm the source release manifest and candidate ordering
against the active wrapper. Install the immutable JXD source release only in
the coordinated VPS window, preserving the existing 5-minute supervisor cron,
settlement lock, 20-fixture/two-cohort limits, and rollback artifact. Observe
ordinary runs with a normal on-time slate and a late-provider control. An
on-time finished target should receive a bounded first detail read and normal
confirmation; a provider that remains in play must stay pending and leave a
visible deadline warning or miss. Check accepted snapshot, change event and
published generation separately from an authenticated customer leaderboard
read. Preserve the original missed-deadline rows regardless of recovery.

Rollback is the previous immutable source release and cron pin. The warning
and historical Operations rows are independent and should remain.
