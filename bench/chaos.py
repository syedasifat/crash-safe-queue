import asyncio
import os
import platform
import random
import signal
import subprocess
import sys
import time
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

import redis.asyncio as aioredis
from redis.asyncio import Redis
from redis.exceptions import ConnectionError as RedisConnectionError

from bench.scenarios import SCENARIOS, Scenario
from crashsafe.jobs import produce
from crashsafe.streams import APPLIES, DEAD, GROUP, LEDGER, STREAM, ensure_group

REDIS_URL = "redis://localhost:56379/0"
WORKERS = 4
RECLAIM_IDLE_MS = 1000
WORK_MS = 5
KILL_EVERY_S = 0.5
KILL_FOR_S = 10.0
LIMIT_S = 60.0
POLL_S = 0.25
JOB_SEED = 42
KILL_SEED = 7
SWITCHES = ("FIX_RECLAIM", "FIX_DEAD_LETTER", "FIX_IDEMPOTENT", "FIX_TRIM")

START = "<!-- results:start -->"
END = "<!-- results:end -->"
ROOT = Path(__file__).resolve().parent.parent


@dataclass(frozen=True)
class RunResult:
    lost: int
    duplicates: int
    poison_deliveries: int
    stream_length: int
    used_memory: int
    seconds: float
    timed_out: bool


Row = tuple[Scenario, RunResult, RunResult]


class Pool:
    def __init__(self, env: dict[str, str], seed: int) -> None:
        self.env = env
        self.rng = random.Random(seed)
        self.live: list[subprocess.Popen[bytes]] = []
        self.all: list[subprocess.Popen[bytes]] = []
        self.started = 0

    def start(self) -> None:
        self.started += 1
        env = {**self.env, "WORKER_NAME": f"worker-{self.started}"}
        proc = subprocess.Popen(
            [sys.executable, "-m", "crashsafe"], env=env, cwd=ROOT, stdout=subprocess.DEVNULL
        )
        self.live.append(proc)
        self.all.append(proc)

    def kill_one(self) -> None:
        victim = self.live.pop(self.rng.randrange(len(self.live)))
        victim.kill()
        victim.wait()

    def stop(self) -> None:
        for proc in self.all:
            if proc.poll() is None:
                proc.send_signal(signal.SIGTERM)
        for proc in self.all:
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()


def _env(s: Scenario, fix_on: bool) -> dict[str, str]:
    env = {k: v for k, v in os.environ.items() if k not in SWITCHES}
    env.update({name: "0" for name in SWITCHES})
    env.update(
        {
            "REDIS_URL": REDIS_URL,
            "RECLAIM_IDLE_MS": str(RECLAIM_IDLE_MS),
            "WORK_MS": str(WORK_MS),
            "PYTHONPATH": str(ROOT),
        }
    )
    env.update(s.base)
    env[s.switch] = "1" if fix_on else "0"
    return env


async def _done(r: Redis, good: int) -> bool:
    if await r.hlen(LEDGER) < good:
        return False
    if (await r.xpending(STREAM, GROUP))["pending"]:
        return False
    stream = await r.xinfo_stream(STREAM)
    groups = await r.xinfo_groups(STREAM)
    last = next(g["last-delivered-id"] for g in groups if g["name"] == GROUP)
    return last == stream["last-generated-id"]


async def _poison_deliveries(r: Redis) -> int:
    total = 0
    pending = await r.xpending_range(STREAM, GROUP, "-", "+", 1_000_000)
    for entry in pending:
        found = await r.xrange(STREAM, entry["message_id"], entry["message_id"], count=1)
        if found and found[0][1].get("poison") == "1":
            total += entry["times_delivered"]
    for _id, fields in await r.xrange(DEAD):
        total += int(fields["deliveries"])
    return total


async def _measure(r: Redis, good: int, seconds: float, timed_out: bool) -> RunResult:
    applies = await r.hgetall(APPLIES)
    memory = await r.info("memory")
    return RunResult(
        lost=good - await r.hlen(LEDGER),
        duplicates=sum(int(v) for v in applies.values()) - len(applies),
        poison_deliveries=await _poison_deliveries(r),
        stream_length=await r.xlen(STREAM),
        used_memory=int(memory["used_memory"]),
        seconds=round(seconds, 1),
        timed_out=timed_out,
    )


async def run(s: Scenario, fix_on: bool) -> RunResult:
    r = aioredis.from_url(REDIS_URL, decode_responses=True)
    pool = Pool(_env(s, fix_on), KILL_SEED)
    try:
        await r.flushdb()
        await ensure_group(r)
        jobs = await produce(r, s.jobs, seed=JOB_SEED, poison_every=s.poison_every)
        good = sum(1 for job in jobs if not job.poison)
        for _ in range(WORKERS):
            pool.start()
        began = time.monotonic()
        next_kill = began + KILL_EVERY_S
        timed_out = False
        while True:
            now = time.monotonic()
            if now - began >= LIMIT_S:
                timed_out = True
                break
            if now >= next_kill and now - began <= KILL_FOR_S:
                pool.kill_one()
                pool.start()
                next_kill += KILL_EVERY_S
            if await _done(r, good):
                break
            await asyncio.sleep(POLL_S)
        seconds = time.monotonic() - began
        pool.stop()
        return await _measure(r, good, seconds, timed_out)
    finally:
        pool.stop()
        await r.aclose()


def _value(s: Scenario, result: RunResult) -> str:
    if s.measure == "stream_length":
        mib = result.used_memory / (1024 * 1024)
        noun = "entry" if result.stream_length == 1 else "entries"
        text = f"{result.stream_length:,} {noun}, {mib:.1f} MiB"
    else:
        text = f"{getattr(result, s.measure):,}"
    if result.timed_out:
        text += " (timed out)"
    return text


MEASURES = {
    "lost": "Jobs not done",
    "poison_deliveries": "Poison deliveries",
    "duplicates": "Duplicate applies",
    "stream_length": "Stream length, used_memory",
}


def _table(rows: list[Row], with_seconds: bool) -> str:
    head = "| # | Problem | Fix | Measure | Fix off | Fix on |"
    rule = "|---|---|---|---|---|---|"
    if with_seconds:
        head += " Seconds off / on |"
        rule += "---|"
    lines = [head, rule]
    for s, off, on in rows:
        line = (
            f"| {s.key} | {s.problem} | {s.fix} (`{s.switch}`) | {MEASURES[s.measure]} "
            f"| {_value(s, off)} | {_value(s, on)} |"
        )
        if with_seconds:
            line += f" {off.seconds:.1f} / {on.seconds:.1f} |"
        lines.append(line)
    return "\n".join(lines)


def replace_readme_table(readme: str, rows: list[Row]) -> str:
    start = readme.find(START)
    end = readme.find(END)
    if start == -1 or end == -1 or end < start:
        raise ValueError(f"README has no results markers: {START} ... {END}")
    head = readme[: start + len(START)]
    return f"{head}\n{_table(rows, with_seconds=False)}\n{readme[end:]}"


def results_md(rows: list[Row], machine: str, now: datetime) -> str:
    return "\n".join(
        [
            "# Chaos results",
            "",
            f"The chaos runner wrote this file on {now:%Y-%m-%d %H:%M} UTC on {machine}.",
            "",
            f"Each run starts {WORKERS} worker processes and adds the jobs with seed {JOB_SEED}.",
            f"Every {KILL_EVERY_S} s for the first {KILL_FOR_S:.0f} s, the runner sends SIGKILL "
            "to a random worker and starts a new one.",
            f"The workers use RECLAIM_IDLE_MS={RECLAIM_IDLE_MS} and WORK_MS={WORK_MS}. "
            "Scenario 4 uses WORK_MS=1, so that 20,000 jobs finish inside the time limit.",
            "A run ends when every good job is in the ledger and no entry is pending, "
            f"or at {LIMIT_S:.0f} s.",
            "",
            _table(rows, with_seconds=True),
            "",
            '"timed out" means that the run reached the time limit. '
            "For scenario 1 and scenario 2 with the fix off, that is the expected result: "
            "stuck jobs stay pending, and poison jobs are retried without a limit.",
            "",
            "Scenario 4 reads used_memory from `INFO memory` after the run. "
            "The value includes the ledger, so the difference between the two runs "
            "is the part that comes from the stream.",
            "",
        ]
    )


async def _ping() -> None:
    r = aioredis.from_url(REDIS_URL, decode_responses=True)
    try:
        await r.ping()
    except (RedisConnectionError, OSError) as exc:
        raise SystemExit(f"Redis is not reachable at {REDIS_URL}. Run `make up` first.") from exc
    finally:
        await r.aclose()


async def main() -> None:
    await _ping()
    began = time.monotonic()
    rows: list[Row] = []
    for s in SCENARIOS:
        off = await run(s, fix_on=False)
        print(f"scenario {s.key} off: {_value(s, off)} in {off.seconds:.1f} s", flush=True)
        on = await run(s, fix_on=True)
        print(f"scenario {s.key} on:  {_value(s, on)} in {on.seconds:.1f} s", flush=True)
        rows.append((s, off, on))
    machine = f"{platform.system()} {platform.machine()}, Python {platform.python_version()}"
    (ROOT / "RESULTS.md").write_text(results_md(rows, machine, datetime.now(UTC)))
    print("Wrote RESULTS.md")
    readme = ROOT / "README.md"
    try:
        readme.write_text(replace_readme_table(readme.read_text(), rows))
        print("Updated the README table")
    except (FileNotFoundError, ValueError):
        print("Skipped the README table: README.md is missing or has no results markers")
    print(_table(rows, with_seconds=True))
    print(f"Total time: {time.monotonic() - began:.1f} s")


if __name__ == "__main__":
    asyncio.run(main())
