# Optional fixture component availability

Schedule eligibility, source generation/freshness, schema identity and atomic
publication remain mandatory. A recoverable failure in historical metrics or
card odds may be isolated only after compatible website and Operations readers
have deployed.

The writer gate is **disabled by default**. Enable it with
`FIXTURE_DELIVERY_ALLOW_DEGRADED_COMPONENTS=true` or the explicit publisher
`--allow-degraded-components` argument. GitHub failover reads the repository
variable with the same name and defaults to `false`; the VPS reads its existing
runtime environment. Deploy and verify both paths coherently.

## Release contract

`fixture_delivery_releases.metadata.delivery_components` has this versioned
shape, scoped to that exact release:

```json
{
  "version": 1,
  "schedule": {"state": "ready", "rows": 2},
  "metrics": {"state": "unavailable", "rows": 0, "reason_code": "query_timeout"},
  "odds": {"state": "ready", "rows": 3}
}
```

Schedule is always ready. Each optional component is `ready` or `unavailable`.
Unavailable means zero projection rows, an allowed reason and a matching failed
refresh-run record. Missing manifest is the legacy contract, requiring all
components. Unknown versions/states are not permission to serve partial data.

The only isolated SQL states are:

| SQL state | Manifest reason | Boundary |
| --- | --- | --- |
| `57014` | `query_timeout` | Canceled SQL inside optional history/metrics/odds operation |
| `55P03` | `lock_timeout` | Lock unavailable inside that optional operation |
| `40P01` | `deadlock` | Deadlock abort inside that optional operation |

The optional operation runs inside a savepoint. On an allowed SQL error, rollback
to that savepoint discards all partial writes and restores SQL timeouts. The
failed refresh run is written after rollback. Default optional statement and
lock budgets are 30 and five seconds; bounded overrides are
`FIXTURE_DELIVERY_OPTIONAL_STATEMENT_TIMEOUT_MS` and
`FIXTURE_DELIVERY_OPTIONAL_LOCK_TIMEOUT_MS`.

Python errors, unexplained duplicates, missing/schema-invalid identities,
constraint violations, broken connections and mandatory source/schedule/final
validation failures abort the candidate. A timeout is not a general exception
filter. The prior current pointer remains unchanged after those failures, and
the original failure/audit evidence is retained.

The existing release pin and 540-minute source bound are unchanged. Unavailable
metrics are not zero-valued statistics; unavailable odds are not empty-but-fresh
prices. Consumers must use their existing null/unavailable UI and entitlement
rules. The aggregate `/api/fixtures/list` contract remains strict. The schedule
route may serve the verified schedule; separate enrichment and odds routes may
report typed component-unavailable status without removing fixture cards.

## Audit and recovery

An unavailable optional refresh run has `status='failed'`, `rows_written=0`, and
metadata `component_state`, `reason_code`, `sqlstate`, `error_class`, bounded
`error_message`, `rows_read` and `rows_written`. Operations may classify that as
an intentional degraded release only when the same release's supported manifest
and zero-row projection agree. Arbitrary failed runs remain failures.

Current unavailable components bypass the minimum publication interval and the
semantic no-op shortcut. A subsequent healthy attempt builds a **new release**
even when the schedule/history fingerprint is unchanged. It never refills an
unavailable component under the same release ID. Once every optional component
has recovered, normal verified no-op behavior resumes.

Ready card odds retain the existing independently verified quote reconciliation
contract. The targeted reconciler updates ready odds rows/counts, including the
manifest's row count, under the shared publication advisory lock. It excludes
unavailable and unsupported component manifests, so stale retained pages cannot
receive an undeclared same-ID unavailable-to-ready transition. Quote identity,
timestamp and TTL checks are unchanged.

## Deployment and rollback

1. Deploy the compatible website/API and Operations readers; verify legacy,
   complete and explicit unavailable payloads.
2. Deploy this writer with the gate disabled. Verify a complete normal release.
3. Enable only after isolated fault replay and real customer-path validation.
   Observe component failure alerts independently of schedule availability.
4. Roll back by disabling the gate on all publishers. Keep compatible readers
   and the reconciler exclusion for already-published unavailable releases.
   A recovered all-ready publication receives a new release ID; no expiry is
   extended manually and no data constraint is removed.

The disposable PostgreSQL replay injects every allowed SQL state after writes,
tests simultaneous optional failures, verifies real statement-timeout rollback,
checks that integrity failures still abort, and proves new-release recovery and
targeted quote reconciliation behavior. These local results do not replace
production deployment, authenticated customer checks or scheduled continuity.
