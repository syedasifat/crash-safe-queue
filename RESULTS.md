# Chaos results

The chaos runner wrote this file on 2026-12-02 17:23 UTC on Darwin arm64, Python 3.13.9.

Each run starts 4 worker processes and adds the jobs with seed 42.
Every 0.5 s for the first 10 s, the runner sends SIGKILL to a random worker and starts a new one.
The workers use RECLAIM_IDLE_MS=1000 and WORK_MS=5. Scenario 4 uses WORK_MS=1, so that 20,000 jobs finish inside the time limit.
A run ends when every good job is in the ledger and no entry is pending, or at 60 s.

| # | Problem | Fix | Measure | Fix off | Fix on | Seconds off / on |
|---|---|---|---|---|---|---|
| 1 | A worker dies in the middle of a job | Reclaim idle entries with XAUTOCLAIM (`FIX_RECLAIM`) | Jobs not done | 90 (timed out) | 0 | 60.0 / 16.7 |
| 2 | A job always fails (poison) | Dead-letter after 3 deliveries (`FIX_DEAD_LETTER`) | Poison deliveries | 2,552 (timed out) | 200 | 60.2 / 20.5 |
| 3 | A job is applied twice after a reclaim | Atomic apply that skips a known job id (`FIX_IDEMPOTENT`) | Duplicate applies | 9 | 0 | 17.5 / 17.5 |
| 4 | The stream is never trimmed | XTRIM MINID below the oldest pending id (`FIX_TRIM`) | Stream length, used_memory | 20,000 entries, 4.7 MiB | 1 entry, 4.2 MiB | 20.2 / 21.0 |

"timed out" means that the run reached the time limit. For scenario 1 and scenario 2 with the fix off, that is the expected result: stuck jobs stay pending, and poison jobs are retried without a limit.

Scenario 4 reads used_memory from `INFO memory` after the run. The value includes the ledger, so the difference between the two runs is the part that comes from the stream.
