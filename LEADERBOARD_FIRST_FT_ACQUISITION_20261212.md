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

The target fixture core stamps a current finish-revision observation only
when an uncontradicted finished status and scores first arrive or change.
Repeated exports of the same values retain the stamp. An existing FT row
whose stamp is null stays null on a no-change export; it needs an actual
status or score revision. An in-play or contradicted correction clears the
stamp. Historical rows are not backfilled. This is a serving-DB observation
time, not the provider's first FT availability or the official finish time.

The known active status/score writers are the fixture-core export from the
local provider source (including the rolling P3 and settlement wrappers),
the confirmed-lineup export from that source, the validated provider-snapshot
quarantine recovery score update, and the provider-postponement quarantine
writer. The last writer clears final scores. This stamp records what the
serving fixture core observed; it does not certify SportMonks's earliest FT
response. A stale but internally consistent source correction can generate
one bounded probe, but provider detail must still pass the ordinary checks.

When that stamp is newer than the last detail attempt, one of the existing
ordinary batch slots may retry a launch fixture once 30 minutes have passed
since its last detail attempt, even if an earlier in-play backoff extends
further. The override applies only to the six launch leagues, the first four
hours after kickoff, pending rows without an accepted snapshot, and a future
scheduled attempt. A provider reply that remains in play advances the detail
attempt past the stamp, so later ordinary ticks cannot invoke the same fast
chance. A new trusted status/score revision can create a new chance. It keeps
the existing 20-fixture/two-cohort batch cap, shared writer lease and source
quality confirmation. The live queue uses the retained provider finish time
when known, then the first trusted core finish observation, to keep earlier
deadlines ahead within a cohort. The short due-only lane is unchanged. If the provider
still says in play, the fixture stays pending and cannot publish as FT.
Historical backfills and corrections outside four hours after kickoff cannot
enter the fast gate, even if they create a fresh serving observation.

This removes the specific 60/180-minute scheduling blind spot after target
core FT. It cannot make the provider supply finished detail earlier, and
other higher-priority verified finishes may still use the bounded live slots.

## Replay and acceptance

A read-only SQL replay of the initial gate admitted both original timelines
*conditional on target core FT by 22:15 and 22:30 respectively*. The revised
gate also requires a retained finish revision later than the last detail
attempt. The actual historical core transition times are missing, so the
original two incidents cannot prove that this new signal would have been
available before their deadlines. A local PostgreSQL migration replay checked
the 180-minute delay, one unfinished-provider fast chance, unchanged repeat
exports (including an existing FT row with a null stamp), a later score
correction, a fixture outside the four-hour gate, and a contradicted status. A separate
read-only serving-DB predicate replay passed 6/6 cases, including an ordinary
tick after an unfinished-provider reply. Focused source tests passed. No live
provider request or writer run was triggered.

Apply the schema migration and read back its column/trigger before installing
the immutable JXD source release in a coordinated VPS window. The old worker
ignores the new column, so schema-first is safe. Preserve the existing 5-minute
supervisor cron, settlement lock, 20-fixture/two-cohort limits, and rollback
artifact. Before the pin, replay an ordinary slate's status, score and
delivery-attempt evidence against the revised gate in read-only SQL to show
which current rows would be eligible and their bounded cohort order. This
does not prove the production provider will return FT; the pin and ordinary
run provide that observation. Observe an on-time slate and a late-provider
control: the on-time target should receive one bounded first detail read and
normal stable confirmation; an unfinished provider must stay pending, advance
the last attempt beyond the stamp, and retain a visible warning or miss.
Check accepted snapshot, change event and published generation separately
from an authenticated customer leaderboard read. Preserve historical misses.

Rollback the source release to the prior immutable pin first. The nullable
stamp/trigger is additive and can stay until a separate reversible migration
removes it; the warning and historical Operations rows remain independent.
