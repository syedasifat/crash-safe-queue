import asyncio

import pytest

from crashsafe.jobs import produce
from crashsafe.settings import Settings
from crashsafe.streams import LEDGER, RECLAIMED, ensure_group
from crashsafe.worker import Worker
from tests.helpers import crash_one


@pytest.mark.parametrize("fix, done", [(False, 0), (True, 1)])
async def test_job_of_dead_worker(r, fix, done):
    s = Settings(fix_reclaim=fix, reclaim_idle_ms=50, work_ms=1, batch=1)
    await ensure_group(r)
    await produce(r, 1, seed=1)
    await crash_one(r, s, "before_apply")
    await asyncio.sleep(0.06)
    live = Worker(r, "live", s)
    while await live.step():
        pass
    assert await r.hlen(LEDGER) == done


async def test_reclaim_counts_reclaimed_entries(r):
    s = Settings(fix_reclaim=True, reclaim_idle_ms=50, work_ms=1, batch=1)
    await ensure_group(r)
    await produce(r, 1, seed=1)
    await crash_one(r, s, "before_apply")
    await asyncio.sleep(0.06)
    live = Worker(r, "live", s)
    while await live.step():
        pass
    assert int(await r.get(RECLAIMED)) == 1
