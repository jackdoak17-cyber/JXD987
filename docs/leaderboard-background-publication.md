# Wider leaderboard publication

The dedicated six-league worker remains the primary publisher. The wider
timer offers two staggered opportunities in each five-minute period. It reuses the
installed immutable dedicated-lane wrapper and its existing exact-cohort
option. The database role, publication transaction, resource accounting, job
cap, source-heavy lock and worker release pin remain governed by that wrapper.
The timer skips the hourly certification admission slot, an active certification,
the P3 reserve, an inactive or paused worker, an incomplete launch cohort
and low VPS storage. A slot needs the full service budget before a protected
window begins. An already-running slice consumes the opportunity without
starting another worker. Read-only selection
uses the same operational or rolling cohort identity as the website.

The timer checks the supported scope for committed changes, capture work and
unfinished generations. It admits one cohort per invocation. Older attempts
get priority so a busy cohort cannot monopolize the additional slots. Record a
cohort's rotation only after the dedicated wrapper reports its committed
receipt. A guarded deferral retains the cohort's place in line.
Automatic freshness still needs live evidence across complete cohort
generations and fresh authenticated wider rankings.

Estimate capacity from committed host receipts. Measure captures and
generation jobs independently alongside source arrivals and actual published
cursor movement. Timer launches and failed admissions do not count as service.

## Install and verify

1. Verify the installed launch schedule and P3 UTC cadence. Verify the
   background runtime manifest and the exact installed dedicated-worker pin.
   Use a root-owned environment file with `LEADERBOARD_BACKGROUND_SCRIPT`
   and `LEADERBOARD_BACKGROUND_WORKER`. Keep the existing database credential
   in its approved store.
2. Use `--dry-run` to inspect read-only scope, then install both units and
   confirm their calendar. The installed service has no manual cohort
   override. Confirm active source reconciliation and certifications retain
   priority and check the first ordinary worker receipt.
3. Compare exact committed and published cursors, generation job success,
   source health and customer API results. An admitted slice or a green
   systemd exit alone cannot certify publication. Recheck ordinary group
   freshness after the initial backlog drains.

Disable the timer to pause the additional lane. Let in-flight work exit under
the existing bounded worker and preserve its published generations, durable
jobs and receipts. The dedicated six-league cron stays available.
