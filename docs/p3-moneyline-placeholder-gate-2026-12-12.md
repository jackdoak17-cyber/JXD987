# P3 moneyline publication placeholder gate — 12 December 2026

The ordinary 09:24 P3 attempt on immutable runtime `617c395` accepted the
provider-backed eligibility policy: 232 P3-scope fixtures, 231 eligible, and
one excluded fresh placeholder, fixture `19914176` in league 779. The P3 odds
fetch completed for 231 fixtures and staged 98,751 rows. Publication rolled
back at 09:27:09 UTC in `moneyline_validation`, before commit.

The saved `/tmp/moneyline_coverage_report_p3.json` generated at 09:27:09 has
one failing league: 779 at 2/3 complete, missing only `19914176`. It records
19 accepted producer-reported provider gaps, zero pipeline failures, one
unresolved item (`19914176`, `EVIDENCE_MISSING`), and zero provider report
errors. The P3 report generated at 09:26:15 correctly has no moneyline row for
the excluded fixture, so the publication validator must apply the same
provider-backed fixture eligibility before measuring coverage. The 19 gap
claims are scoped to that producer report; no separate raw-response oracle was
available during this run.

At the failed run's timestamp, `public.fixtures` showed fixture `19914176` as
future NS, both provider placeholder flags true, all four score fields null,
and `provider_observed_at` 06:17:34 UTC. A read-only query using the new SQL
predicate and the P3 report's sole certified candidate matched exactly one
fixture. Removing only that fixture changes league 779 from 2/3 to 2/2; the
other 19 existing provider-gap classifications are unchanged. This is a
historical replay, not proof that a future scheduled run will commit.

## Guard contract

The validator accepts candidate exclusions only from a fresh P3 report with
the exact `provider-placeholder-v1` policy, a scope hash, distinct eligible
fixture IDs, complete per-eligible-fixture moneyline evidence, and distinct
excluded IDs with the expected reason and fresh provider observation. A
candidate is excluded by the coverage query only while its own current
`public.fixtures` row independently has both flags true, is future and NS,
has no full or half-time scores, and has a provider observation no older than
36 hours. The P3 eligibility report also applies the source-side
`has_provider_scores` check, which has no corresponding public column.

Missing, stale, malformed, contradictory, scored, or overdue cases stay in
coverage and fail if prices or provider evidence are absent. The exclusion
uses a policy-backed candidate set, not a fixture allowlist. Offered prices
that fail to reach storage still produce `PIPELINE_FAILURE`; incomplete odds
responses remain unresolved. Existing no-offer classification is unchanged.

The report records each candidate's fixture and league IDs, provider
observation time, report generation time, policy version, and scope hash. The
coverage query decides whether the current database row actually qualifies.
The global publication transaction and prior usable quote safeguards remain
unchanged. Activation requires a new immutable runtime with the regenerated
manifest; this source change does not update cron or the installed release.
