# Chaos results

The chaos runner wrote this file on 2026-12-02 17:53 UTC on Darwin arm64, Python 3.12.11.

Each run starts 4 worker processes and adds the jobs with seed 42.
The runner waits until all the workers are registered in the consumer group.
Then it sends SIGKILL to a random worker every 0.5 s, 20 times, and starts a new worker after each kill.
The workers use RECLAIM_IDLE_MS=1000.
A run ends when every entry is delivered and no entry is pending, so every job is done or dead-lettered, or at 60 s.

| # | Jobs | WORK_MS | Poison every | Switches on in both runs |
|---|---|---|---|---|
| 1 | 5,000 | 5 | none | none |
| 2 | 5,000 | 5 | 100th job | `FIX_RECLAIM` |
| 3 | 5,000 | 5 | none | `FIX_RECLAIM` |
| 4 | 20,000 | 1 | none | `FIX_RECLAIM` |

| # | Problem | Fix | Measure | Fix off | Fix on | Seconds off / on | Reclaimed off / on | Good jobs dead-lettered off / on | used_memory off / on |
|---|---|---|---|---|---|---|---|---|---|
| 1 | A worker dies in the middle of a job | Reclaim idle entries with XAUTOCLAIM (`FIX_RECLAIM`) | Jobs not done | 98 (timed out) | 0 | 60.2 / 17.2 | 0 / 101 | 0 / 0 | 2.5 MiB / 2.5 MiB |
| 2 | A job always fails (poison) | Dead-letter on the 4th delivery (MAX_DELIVERIES=3) (`FIX_DEAD_LETTER`) | Poison deliveries | 2,541 (timed out) | 200 | 60.2 / 20.3 | 2,599 / 249 | 0 / 0 | 2.5 MiB / 2.5 MiB |
| 3 | A job is applied twice after a reclaim | Atomic apply that skips a known job id (`FIX_IDEMPOTENT`) | Duplicate applies | 11 | 0 | 17.2 / 17.5 | 100 / 114 | 0 / 0 | 2.5 MiB / 2.5 MiB |
| 4 | The stream is never trimmed | XTRIM MINID below the oldest pending id (`FIX_TRIM`) | Stream memory (`MEMORY USAGE`), stream length | 587.9 KiB stream memory (20,000 entries) | 15.0 KiB stream memory (141 entries) | 20.5 / 20.2 | 101 / 92 | 0 / 0 | 4.8 MiB / 4.3 MiB |

"timed out" means that the run reached the time limit. For scenario 1 and scenario 2 with the fix off, that is the expected result: stuck jobs stay pending, and poison jobs are retried without a limit.

"Reclaimed" is the number of entries that live workers took over with XAUTOCLAIM. A value above 0 in a fix-on run shows that the kills hit jobs in progress.

"Good jobs dead-lettered" counts good jobs that reached the delivery limit because the kills hit them more than 3 times. The count includes a delivery that a crash ended. These jobs are not lost: they wait in `jobs:dead` for a person to check them.

For scenario 4, stream memory is `MEMORY USAGE jobs SAMPLES 0` after the run. used_memory is from `INFO memory` and includes the ledger and the other keys.
