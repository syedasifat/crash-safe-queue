import asyncio
from typing import Literal

from redis.asyncio import Redis

from crashsafe.handler import PoisonError, apply
from crashsafe.jobs import Job
from crashsafe.settings import Settings
from crashsafe.streams import DEAD, GROUP, RECLAIMED, STREAM


async def trim(r: Redis) -> int:
    groups = await r.xinfo_groups(STREAM)
    last = next(g["last-delivered-id"] for g in groups if g["name"] == GROUP)
    pending = await r.xpending(STREAM, GROUP)
    if pending["pending"]:
        minid = pending["min"]
    else:
        if last == "0-0":
            return 0
        ms, seq = last.split("-")
        minid = f"{ms}-{int(seq) + 1}"
    return await r.xtrim(STREAM, minid=minid, approximate=False)


class SimulatedCrash(Exception):
    pass


class Worker:
    def __init__(
        self,
        r: Redis,
        name: str,
        settings: Settings,
        crash_at: Literal["before_apply", "after_apply"] | None = None,
    ) -> None:
        self.r = r
        self.name = name
        self.settings = settings
        self.crash_at = crash_at
        self.last_errors: dict[str, str] = {}
        self.handled_total = 0

    async def reclaim(self) -> list[tuple[str, dict[str, str]]]:
        _next_id, entries, *_deleted = await self.r.xautoclaim(
            STREAM,
            GROUP,
            self.name,
            min_idle_time=self.settings.reclaim_idle_ms,
            start_id="0-0",
            count=self.settings.batch,
        )
        if entries:
            await self.r.incrby(RECLAIMED, len(entries))
        return entries

    async def step(self) -> int:
        handled = 0
        if self.settings.fix_reclaim:
            for entry_id, fields in await self.reclaim():
                if self.settings.fix_dead_letter and await self._dead_letter(entry_id, fields):
                    handled += 1
                    continue
                await self._handle(entry_id, fields)
                handled += 1
        resp = await self.r.xreadgroup(
            GROUP, self.name, {STREAM: ">"}, count=self.settings.batch, block=100
        )
        for _stream, entries in resp or []:
            for entry_id, fields in entries:
                await self._handle(entry_id, fields)
                handled += 1
        if self.settings.fix_trim and handled:
            before = self.handled_total
            self.handled_total += handled
            if self.handled_total // 100 > before // 100:
                await trim(self.r)
        return handled

    async def _dead_letter(self, entry_id: str, fields: dict[str, str]) -> bool:
        pending = await self.r.xpending_range(STREAM, GROUP, entry_id, entry_id, 1)
        if not pending or pending[0]["times_delivered"] <= self.settings.max_deliveries:
            return False
        error = self.last_errors.pop(entry_id, "max deliveries")
        async with self.r.pipeline(transaction=True) as pipe:
            pipe.xadd(DEAD, {**fields, "deliveries": pending[0]["times_delivered"], "error": error})
            pipe.xack(STREAM, GROUP, entry_id)
            await pipe.execute()
        return True

    async def _handle(self, entry_id: str, fields: dict[str, str]) -> None:
        job = Job.from_fields(fields)
        pause = self.settings.work_ms / 1000
        await asyncio.sleep(pause)
        if self.crash_at == "before_apply":
            raise SimulatedCrash(self.name)
        try:
            await apply(self.r, job, self.settings.fix_idempotent)
        except PoisonError as exc:
            self.last_errors[entry_id] = str(exc)
            return
        if self.crash_at == "after_apply":
            raise SimulatedCrash(self.name)
        await asyncio.sleep(pause)
        await self.r.xack(STREAM, GROUP, entry_id)
        self.last_errors.pop(entry_id, None)

    async def run(self, stop: asyncio.Event) -> None:
        while not stop.is_set():
            await self.step()
