# Leaderboard source storage/export candidate — 13 December 2026

This is a source-only review candidate. The active `71f2dc7e4134` source pin, trial samples, baseline, publisher and schedules are unchanged. At branch creation, the active runtime's `jxd/sync.py`, `scripts/reconcile_stats_provider_queue.py` and `scripts/export_to_supabase.py` matched `main` byte for byte.

## Measured reason

Persisted `71f2` ordinary runs and full VPS source reports place the slow work after provider fetch:

| Run (UTC) | Selected / accepted | Provider | Source store | Export | Export mode |
| --- | ---: | ---: | ---: | ---: | --- |
| 12 Dec 21:24 | 20 / 20 | 1.209 s | 104.902 s | 69.675 s | batch |
| 12 Dec 21:39 | 20 / 19 | 1.272 s | 33.377 s | 25.871 s | batch |
| 12 Dec 23:08 | 11 / 11 | 1.059 s | 69.824 s | 75.400 s | 11 individual retries |

The first run overlapped P3 capture. Host ten-minute CPU/load samples and the other reported overlapping jobs support contention, but cannot assign every second to one process. Removing duplicate SQLite detail writes alone cannot address the 75.4-second retry export stage.

## Change and safety boundary

- Keep the original ordered full-detail write path for normal source storage, including null and valued duplicates of the same stat. The helper runs only for the separate change-log path, so source storage no longer writes valued details twice.
- For two or more retry fixtures with known positive attempt counts and snapshot IDs, use the existing bounded exporter batch protocol. First attempts and retries stay in separate groups. A single retry or any incomplete attempt/snapshot identity uses the existing individual command. The exporter still calls the guarded atomic fixture RPC in its own transaction for each fixture, applies the same quarantine/recovery checks, and reports each fixture's outcome. An absent, inconsistent or ambiguous batch report fails the whole group closed without an immediate replay.
- Record per-fixture source-store time and per-command export time/outcome in the existing report. No provider calls, work-unit cap, two-cohort slot, launch-first order, stable sparse confirmation, 90-minute deadline evidence, season metadata rules, or promotion threshold change.

## Focused proof and release limit

The latest focused run passed 32 tests, including both mixed duplicate-detail orders with and without raw retention, existing valued/null retry storage, a disposable PostgreSQL two-fixture batch and second revised-snapshot batch with source/serving parity and distinct snapshot IDs, retry partial-failure isolation, missing report refusal, sparse first-confirmation refusal before a two-retry batch, and season metadata retention. Earlier focused launch deadline/cohort selection tests also passed. Runtime manifest verification and Python compilation pass. These tests establish safety and fewer retry exporter invocations; they do not prove the 20-comparable-run/1.10 p95 admission gate. Only genuine ordinary runs under the existing limits can do that.

Review the exact immutable candidate and a metadata-safe rollback before any source cron or trial rotation. The existing baseline `d8a8788635c1` is not a safe metadata rollback. Keep the current trial's audit and samples; the parent release owner decides its disposition.
