# Crash-safe queue

A Redis Streams job queue with four failure problems, each with a measured fix.

Each fix has an on/off switch. `make chaos` starts worker processes, kills them on purpose, and measures every problem with the fix off and on. The runner writes the results to [RESULTS.md](RESULTS.md) and to the table below.

<!-- results:start -->
| # | Problem | Fix | Measure | Fix off | Fix on |
|---|---|---|---|---|---|
| 1 | A worker dies in the middle of a job | Reclaim idle entries with XAUTOCLAIM (`FIX_RECLAIM`) | Jobs not done | 87 (timed out) | 0 |
| 2 | A job always fails (poison) | Dead-letter after 3 deliveries (`FIX_DEAD_LETTER`) | Poison deliveries | 2,531 (timed out) | 200 |
| 3 | A job is applied twice after a reclaim | Atomic apply that skips a known job id (`FIX_IDEMPOTENT`) | Duplicate applies | 9 | 0 |
| 4 | The stream is never trimmed | XTRIM MINID below the oldest pending id (`FIX_TRIM`) | Stream memory (`MEMORY USAGE`), stream length | 587.2 KiB stream memory (20,000 entries) | 11.6 KiB stream memory (1 entry) |
<!-- results:end -->

The full table (seconds, reclaimed entries, good jobs dead-lettered, `used_memory`) and the machine details are in [RESULTS.md](RESULTS.md). The [case study](CASE_STUDY.md) explains each problem, how to detect it, and the fix.

## Quick start

You need Docker and [uv](https://docs.astral.sh/uv/).

```bash
make up      # start Redis 7 on port 56379
make chaos   # kill workers on purpose, measure each fix off and on, write RESULTS.md
make test    # prove each fix with a deterministic, in-process crash
```

Redis listens on port `56379`, so the demo does not conflict with other local Redis servers. The tests use logical database 15 and flush it before each test.

## The switches

Each environment variable turns on one fix. The default is `0` (unsafe).

| Variable | Fix |
|---|---|
| `FIX_RECLAIM` | Live workers take over idle pending entries with `XAUTOCLAIM`. |
| `FIX_DEAD_LETTER` | An entry that exceeds `MAX_DELIVERIES` (default 3) moves to `jobs:dead`. |
| `FIX_IDEMPOTENT` | A Lua script applies the job and records its id in one atomic step, and skips a known id. |
| `FIX_TRIM` | The worker trims the stream with `XTRIM MINID` below the oldest pending id. |

Other settings: `REDIS_URL`, `RECLAIM_IDLE_MS` (default 1000), `WORK_MS` (default 2).

## What crash-safe means here

The queue gives at-least-once delivery: a job that a worker takes is delivered again until a worker acknowledges it. A worker can crash after it applies the job and before it acknowledges the job, so the same job can run twice. The idempotent handler makes the second run have no effect. At-least-once delivery plus an idempotent handler gives the correct end state. This repository does not claim exactly-once delivery.

## How the measurement works

- Each run starts 4 worker processes and adds the jobs with a fixed seed.
- The runner sends `SIGKILL` to a random worker every 0.5 s, 20 times, and starts a new worker after each kill.
- A run ends when every entry is delivered and no entry is pending, or at 60 s.
- The runner stops with a clear message if Redis is not reachable.

## Layout

```
crashsafe/    worker, handler, job model, settings
bench/        scenarios and the chaos runner
tests/        pytest: each fix is proved with a deterministic crash
```

## License

MIT
