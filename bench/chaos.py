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
from redis.exceptions import TimeoutError as RedisTimeoutError

from bench.scenarios import SCENARIOS, Scenario
from crashsafe.jobs import produce
from crashsafe.settings import Settings
from crashsafe.streams import APPLIES, DEAD, GROUP, LEDGER, RECLAIMED, STREAM, ensure_group

REDIS_URL = "redis://localhost:56379/0"
WORKERS = 4
RECLAIM_IDLE_MS = 1000
WORK_MS = 5
KILL_EVERY_S = 0.5
KILL_FOR_S = 10.0
KILLS = int(KILL_FOR_S / KILL_EVERY_S)
READY_LIMIT_S = 20.0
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
    dead_good: int
    duplicates: int
    poison_deliveries: int
    stream_length: int
    stream_memory: int
    used_memory: int
    reclaimed: int
    seconds: float
    timed_out: bool


Row = tuple[Scenario, RunResult, RunResult]


class Pool:
    def __init__(self, env: dict[str, str], seed: int) -> None:
        self.env = env
        self.rng = random.Random(seed)
        self.live: list[subprocess.Popen[bytes]] = []
        self.all: list[subprocess.Popen[bytes]] = []
        self.names: dict[int, str] = {}
        self.started = 0

    def start(self) -> None:
        self.started += 1
        name = f"worker-{self.started}"
        env = {**self.env, "WORKER_NAME": name}
        proc = subprocess.Popen(
            [sys.executable, "-m", "crashsafe"], env=env, cwd=ROOT, stdout=subprocess.DEVNULL
        )
        self.names[proc.pid] = name
        self.live.append(proc)
        self.all.append(proc)

    def check(self) -> None:
        for proc in self.live:
            code = proc.poll()
            if code is not None:
                raise RuntimeError(
                    f"{self.names[proc.pid]} exited on its own with exit code {code}"
                )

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


async def _done(r: Redis) -> bool:
    if (await r.xpending(STREAM, GROUP))["pending"]:
        return False
    stream = await r.xinfo_stream(STREAM)
    groups = await r.xinfo_groups(STREAM)
    last = next(g["last-delivered-id"] for g in groups if g["name"] == GROUP)
    return last == stream["last-generated-id"]


async def _wait_ready(r: Redis, pool: Pool) -> None:
    deadline = time.monotonic() + READY_LIMIT_S
    while len(await r.xinfo_consumers(STREAM, GROUP)) < WORKERS:
        pool.check()
        if time.monotonic() > deadline:
            raise RuntimeError(f"the {WORKERS} workers did not start in {READY_LIMIT_S:.0f} s")
        await asyncio.sleep(0.05)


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


async def _measure(r: Redis, good: set[str], seconds: float, timed_out: bool) -> RunResult:
    applies = await r.hgetall(APPLIES)
    done = set(await r.hkeys(LEDGER))
    dead = {fields["id"] for _id, fields in await r.xrange(DEAD)}
    memory = await r.info("memory")
    stream_memory = await r.memory_usage(STREAM, samples=0)
    return RunResult(
        lost=len(good - done - dead),
        dead_good=len(good & dead),
        duplicates=sum(int(v) for v in applies.values()) - len(applies),
        poison_deliveries=await _poison_deliveries(r),
        stream_length=await r.xlen(STREAM),
        stream_memory=int(stream_memory or 0),
        used_memory=int(memory["used_memory"]),
        reclaimed=int(await r.get(RECLAIMED) or 0),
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
        good = {job.id for job in jobs if not job.poison}
        for _ in range(WORKERS):
            pool.start()
        await _wait_ready(r, pool)
        began = time.monotonic()
        next_kill = began + KILL_EVERY_S
        kills = 0
        timed_out = False
        while True:
            pool.check()
            now = time.monotonic()
            if now - began >= LIMIT_S:
                timed_out = True
                break
            if kills < KILLS and now >= next_kill:
                pool.kill_one()
                pool.start()
                kills += 1
                next_kill += KILL_EVERY_S
            if await _done(r):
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
        kib = result.stream_memory / 1024
        noun = "entry" if result.stream_length == 1 else "entries"
        text = f"{kib:,.1f} KiB stream memory ({result.stream_length:,} {noun})"
    else:
        text = f"{getattr(result, s.measure):,}"
    if result.timed_out:
        text += " (timed out)"
    return text


MEASURES = {
    "lost": "Jobs not done",
    "poison_deliveries": "Poison deliveries",
    "duplicates": "Duplicate applies",
    "stream_length": "Stream memory (`MEMORY USAGE`), stream length",
}


def _mib(n: int) -> str:
    return f"{n / (1024 * 1024):.1f} MiB"


def _setup(rows: list[Row]) -> str:
    lines = [
        "| # | Jobs | WORK_MS | Poison every | Switches on in both runs |",
        "|---|---|---|---|---|",
    ]
    for s, _off, _on in rows:
        work_ms = s.base.get("WORK_MS", str(WORK_MS))
        poison = f"{s.poison_every}th job" if s.poison_every else "none"
        base = ", ".join(f"`{k}`" for k, v in s.base.items() if k.startswith("FIX_") and v == "1")
        lines.append(f"| {s.key} | {s.jobs:,} | {work_ms} | {poison} | {base or 'none'} |")
    return "\n".join(lines)


def _table(rows: list[Row], with_seconds: bool) -> str:
    head = "| # | Problem | Fix | Measure | Fix off | Fix on |"
    rule = "|---|---|---|---|---|---|"
    if with_seconds:
        head += (
            " Seconds off / on | Reclaimed off / on | Good jobs dead-lettered off / on "
            "| used_memory off / on |"
        )
        rule += "---|---|---|---|"
    lines = [head, rule]
    for s, off, on in rows:
        line = (
            f"| {s.key} | {s.problem} | {s.fix} (`{s.switch}`) | {MEASURES[s.measure]} "
            f"| {_value(s, off)} | {_value(s, on)} |"
        )
        if with_seconds:
            line += (
                f" {off.seconds:.1f} / {on.seconds:.1f} | {off.reclaimed:,} / {on.reclaimed:,} "
                f"| {off.dead_good} / {on.dead_good} "
                f"| {_mib(off.used_memory)} / {_mib(on.used_memory)} |"
            )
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
            "The runner waits until all the workers are registered in the consumer group.",
            f"Then it sends SIGKILL to a random worker every {KILL_EVERY_S} s, {KILLS} times, "
            "and starts a new worker after each kill.",
            f"The workers use RECLAIM_IDLE_MS={RECLAIM_IDLE_MS}.",
            "A run ends when every entry is delivered and no entry is pending, "
            f"so every job is done or dead-lettered, or at {LIMIT_S:.0f} s.",
            "",
            _setup(rows),
            "",
            _table(rows, with_seconds=True),
            "",
            '"timed out" means that the run reached the time limit. '
            "For scenario 1 and scenario 2 with the fix off, that is the expected result: "
            "stuck jobs stay pending, and poison jobs are retried without a limit.",
            "",
            '"Reclaimed" is the number of entries that live workers took over with XAUTOCLAIM. '
            "A value above 0 in a fix-on run shows that the kills hit jobs in progress.",
            "",
            '"Good jobs dead-lettered" counts good jobs that reached the delivery limit '
            f"because the kills hit them more than {Settings().max_deliveries} times. "
            "The dead letter counts every delivery, also one that a crash ended. "
            "These jobs are not lost: they wait in `jobs:dead` for a person to check them.",
            "",
            "For scenario 4, stream memory is `MEMORY USAGE jobs SAMPLES 0` after the run. "
            "used_memory is from `INFO memory` and includes the ledger and the other keys.",
            "",
        ]
    )


async def _ping() -> None:
    r = aioredis.from_url(REDIS_URL, decode_responses=True)
    try:
        await r.ping()
    except (RedisConnectionError, RedisTimeoutError, OSError) as exc:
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
