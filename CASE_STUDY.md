# Case study: four ways a Redis Streams queue loses or wastes work

This case study uses one worker program for Redis Streams. The stream is `jobs`, the consumer group is `workers`, and the dead-letter stream is `jobs:dead`. A job has an `id` and an `amount`. The handler adds the `amount` to a ledger (a Redis hash with one field for each job) and to a running total.

Each fix has a switch. The chaos runner starts 4 worker processes, sends `SIGKILL` to a random worker every 0.5 s (20 times), and starts a new worker after each kill. It measures the same load and the same machine with the fix off and on.

All numbers come from [RESULTS.md](RESULTS.md).

## What crash-safe means here

Redis Streams gives **at-least-once delivery**. A job stays in the pending entries list (PEL) of a consumer until a worker sends `XACK`. If the worker dies first, the job needs a new delivery.

At-least-once delivery means that the same job can run twice. The fix for that is an **idempotent handler**, not a claim of exactly-once delivery. This case study does not claim exactly-once delivery. It claims the correct end state: the handler applies each job at most once, and a job that fails every time goes to the dead letter.

---

## 1. A worker dies in the middle of a job

**Symptom.** A worker reads a job with `XREADGROUP` and dies. The job never finishes. No error appears anywhere.

**How to detect it.** Run `XPENDING jobs workers`. The pending count does not go down, and the smallest pending id gets older. Run `XINFO CONSUMERS jobs workers`. A dead consumer shows a growing `idle` value and a non-zero `pending` value. Nobody reads the PEL of a dead consumer, so the entries stay there.

**Fix** (`FIX_RECLAIM`). Each live worker runs `XAUTOCLAIM` for entries that are idle for longer than `RECLAIM_IDLE_MS`. The idle limit must be longer than the time a worker holds a full batch, or a worker takes a job from a live worker.

**Result.** The run has 5,000 jobs and 20 kills.

| | Fix off | Fix on |
|---|---|---|
| Jobs not done | 98 (timed out) | 0 |
| Seconds | 60.2 | 17.2 |
| Entries reclaimed | 0 | 101 |

With the fix off, the run reaches the 60 s limit, because the stuck jobs stay pending. With the fix on, the live workers take over 101 entries, and the run ends when all jobs are done.

---

## 2. A job that always fails

**Symptom.** One job raises an error on every try. The worker does not acknowledge it, so the stream delivers it again. The job takes worker time from good jobs, and it never leaves.

**How to detect it.** Run `XPENDING jobs workers - + 10`. Each row shows the entry id, the consumer, the idle time and the **delivery count**. A poison job has a high delivery count that keeps growing. In `XINFO GROUPS jobs`, the `pending` value does not reach 0.

**Fix** (`FIX_DEAD_LETTER`). Before a worker handles a reclaimed entry, it reads the delivery count. If the count is greater than `MAX_DELIVERIES` (3), the worker runs `XADD jobs:dead` and `XACK` in one transaction. The dead-letter entry keeps the fields of the job, the delivery count and the last error.

**Result.** The run has 5,000 jobs. Every 100th job is poison, and the reclaim fix is on in both runs.

| | Fix off | Fix on |
|---|---|---|
| Poison deliveries | 2,541 (timed out) | 200 |
| Seconds | 60.2 | 20.3 |
| Entries reclaimed | 2,599 | 249 |

With the fix off, the poison jobs are delivered without a limit, and the run reaches the 60 s limit. With the fix on, 200 poison deliveries remain: 50 poison jobs, 4 deliveries each. The handler fails 3 times, and the 4th delivery moves the job to `jobs:dead`.

**The trade-off: the delivery count is not the failure count.** Redis increases the delivery count on every delivery. That includes a delivery after a worker crash. So a good job that meets many crashes can reach the limit and go to the dead letter. The `Good jobs dead-lettered` column in RESULTS.md counts these jobs. It is 0 in the one run with the dead letter on (scenario 2, fix on). The risk grows with more kills or a lower `MAX_DELIVERIES`. These jobs are not lost. They wait in `jobs:dead` for a person to check them.

There is a second effect. A worker can apply a job, crash before the `XACK`, and then the stream delivers the job again. If this delivery is over the limit, the worker dead-letters the job. So a dead-lettered job is **not proof that its side effect did not run**. The person who replays a job from `jobs:dead` must rely on the idempotent apply (problem 3), which skips a job id that the ledger already has.

A production system separates the two numbers. It keeps its own failure count that only the handler errors increase, or it checks the ledger before it dead-letters a job. This repository does not build either one, because the demo keeps the worker small.

---

## 3. A job is applied twice after a reclaim

**Symptom.** The ledger total does not equal the sum of the job amounts. A customer is charged twice, or a counter is too high.

**How to detect it.** Compare the running total with the sum of the ledger values. Look at the apply counter for each job id (the `applies` hash): a value above 1 is a duplicate. In the stream, the same entry shows a delivery count above 1 in `XPENDING`. The sequence is: the worker applies the job, the worker dies before `XACK`, and a second worker gets the job through `XAUTOCLAIM` and applies it again.

**Fix** (`FIX_IDEMPOTENT`). The handler runs one Lua script. The script runs `HSETNX` on the ledger with the job id. If the field is new, the script adds the amount to the total and counts the apply. If the field exists, the script does nothing. Redis runs the script as one atomic step, so a crash cannot leave the ledger and the total out of step.

**Result.** The run has 5,000 jobs, and the reclaim fix is on in both runs.

| | Fix off | Fix on |
|---|---|---|
| Duplicate applies | 11 | 0 |
| Entries reclaimed | 100 | 114 |
| Seconds | 17.2 | 17.5 |

The runs reclaim 100 and 114 entries. The fix does not prevent the second delivery. It makes the second delivery harmless. This is the difference between at-least-once delivery and a correct result.

---

## 4. The stream is never trimmed

**Symptom.** Redis memory grows with every job, even when the queue is empty. A stream keeps an entry after a worker acknowledges it. `XACK` removes the entry from the PEL only.

**How to detect it.** Run `XLEN jobs` and look at the length after all jobs are done. Run `MEMORY USAGE jobs SAMPLES 0` for the memory of the stream. Run `INFO memory` and watch `used_memory` over time.

**Fix** (`FIX_TRIM`). Each worker runs `XTRIM jobs MINID <id>` after every 100 entries that it handles.

**Warning: `XTRIM MAXLEN` can delete pending entries.** `MAXLEN` keeps the newest N entries and does not look at the PEL. If a slow or crashed consumer holds an old entry, `MAXLEN` deletes it from the stream. The PEL still lists the id, but the data is gone. A later `XAUTOCLAIM` cannot return the job, and the job is lost. `MAXLEN` can also delete entries that no worker has read yet.

**Why the fix uses `MINID`.** `MINID` trims by id, so the worker chooses a safe boundary:

- If entries are pending, the boundary is the oldest pending id (from `XPENDING`). The worker never deletes a pending entry.
- If no entry is pending, the boundary is the id after the group's `last-delivered-id` (from `XINFO GROUPS`). The worker never deletes an entry that no worker has read yet.

The worker reads the boundary from the group state before it trims. The worker reads `last-delivered-id` first and `XPENDING` second. If no entry is pending at the second read, every entry up to the first id is acknowledged. It uses exact trimming (no `~`), so the boundary holds.

Redis 8.2 and later can do this on the server with `XTRIM ... ACKED`. This demo pins Redis 7.

**Result.** The run has 20,000 jobs, and the reclaim fix is on in both runs.

| | Fix off | Fix on |
|---|---|---|
| Stream memory (`MEMORY USAGE`) | 587.9 KiB | 15.0 KiB |
| Stream length | 20,000 entries | 141 entries |
| `used_memory` | 4.8 MiB | 4.3 MiB |
| Seconds | 20.5 | 20.2 |

The stream memory is the headline measure. `used_memory` falls less, because it also includes the ledger and the other keys. In this run, the trim changed the run time by 0.3 s. Each worker trims after every 100 entries that it handles, so the entries after the last trim stay in the stream.

---

## Summary

| # | Problem | How to detect it | Result |
|---|---|---|---|
| 1 | A worker dies in the middle of a job | `XPENDING` count stays above 0; a dead consumer has a high `idle` in `XINFO CONSUMERS` | 98 jobs not done (timed out) → 0 |
| 2 | A job always fails | `XPENDING` delivery count keeps growing | 2,541 poison deliveries (timed out) → 200 |
| 3 | A job is applied twice | Apply counter above 1; total differs from the ledger sum | 11 duplicate applies → 0 |
| 4 | The stream is never trimmed | `XLEN` and `MEMORY USAGE jobs` after the run | 587.9 KiB → 15.0 KiB |

The common method: kill workers on purpose, measure the same load with the fix off and on, and read the stream state with the Redis commands above. The result is at-least-once delivery plus an idempotent handler. It is not exactly-once delivery.
