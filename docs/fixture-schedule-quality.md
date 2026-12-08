# Fixture schedule identity containment

The publisher classifies raw scoped rows before inserting delivery rows. It
keeps the distinct-team database constraint and all existing mandatory
schedule/metrics/odds publication checks.

## Eligibility and limits

An unscored `NS` fixture with identical or missing participants, or missing
required participant metadata, is quarantined from the delivery schedule.
Raw source rows remain unchanged. The same fixture is re-evaluated on every
publication and automatically returns once its identity is valid.

An unresolved `NS` row stays local when its advertised kickoff passes;
`kickoff_passed` records that fact. It does not become a result, historical
metric input, or bettable fixture merely because the clock advanced.
Invalid live/completed/scored identities, conflicting duplicates and unknown
database errors continue to fail the candidate.

Explicit unresolved groups require identical positive participant IDs plus
`TBC`/`TBD` participant metadata. A real team name containing those letters
does not trigger quarantine. Up to 32 unresolved entries in one league/date
scope and 96 across the requested window are allowed. This permits a whole
future playoff scope to be unavailable without suppressing healthy leagues.
Other missing/invalid identities are limited to five rows and one percent
of raw scoped rows, with a one-row allowance for small windows. The exact
effective bounds are included in the manifest. These conservative bounds
must be reviewed if real provider behavior legitimately exceeds them; the
publisher never silently disables them.

Previously published IDs disappearing from the overlapping window must be
accounted for by an explicit source status or date change. A raw deletion or
unexplained missing identity refuses publication. Source joins retain missing
dimension rows so they cannot disappear before the accounting step.

## Versioned quality evidence

`fixture_delivery_releases.metadata.schedule_quality` and the schedule
refresh-run metadata contain version 1 evidence:

- Policy version; classification state (`complete` or `degraded`).
- Requested start date inclusive and requested end date exclusive.
- Raw, accepted, deliberately suppressed and quarantined counts.
- Complete quarantined IDs/reasons, participant IDs and kickoff-passed state.
- Counts by represented league/date scope and the exact rejection limits.
- A canonical input hash.

The manifest accounts for persisted source rows. It is **not** proof that
provider pagination completed, nor does an omitted scope prove no fixtures.
Existing source-freshness and release-expiry checks remain in force.

Classification evidence participates in the semantic fingerprint, and verified
no-ops retain it. A changed quarantine cannot be discarded by a no-op shortcut.
Candidate metadata is committed with the build marker; projection failures
roll back all component writes and persist their failure stage separately.
The JSON report is also written when the run fails.

## Read-only assessment

Use `scripts/refresh_fixture_delivery.py --assess-only` with the same date,
league and source-evidence settings as publication. It opens a read-only,
repeatable-read transaction, validates the schedule and continuity, and returns
the accepted IDs and quality manifest. It acquires no publication lock and
creates no release, refresh-run or projection rows. Source freshness is still
required; this mode is not an expiry bypass. `--dry-run` remains argument-only.

## Regression verification

The fixture `19914176` test uses the identity recorded in the 8 December 2026
incident: MLS, 18 December kickoff, participant `260131` on both sides, `TBC`.
The PostgreSQL replay first reproduces the original named check violation,
then runs the real publisher against valid fixtures from multiple leagues.
It verifies automatic re-admission, atomic rollback, durable failed-attempt
evidence, complete metric identities, no-op quality retention and read-only
assessment behavior.

```sh
python -m pytest -q tests/test_fixture_schedule_quality.py \
  tests/test_refresh_fixture_delivery.py tests/test_fixture_delivery_release.py \
  tests/test_fixture_delivery_publisher_contract.py tests/test_revised_fixture_delivery_contract.py
FIXTURE_TEST_POSTGRES_BIN=/path/to/postgresql/bin \
  python scripts/test_fixture_quality_postgres.py
```

The second command creates and destroys an isolated local database. It does
not accept a production database URL. PostgreSQL server binaries, psycopg2 and
pytest must already be installed.
