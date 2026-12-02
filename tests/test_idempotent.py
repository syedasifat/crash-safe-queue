import asyncio

import pytest

from crashsafe.jobs import produce
from crashsafe.settings import Settings
from crashsafe.streams import APPLIES, TOTAL, ensure_group
from crashsafe.worker import Worker
from tests.helpers import crash_one


@pytest.mark.parametrize("fix, applies", [(False, 2), (True, 1)])
async def test_reclaim_after_side_effect(r, fix, applies):
    s = Settings(fix_reclaim=True, fix_idempotent=fix, reclaim_idle_ms=50, work_ms=1, batch=1)
    await ensure_group(r)
    [job] = await produce(r, 1, seed=1)
    await crash_one(r, s, "after_apply")
    await asyncio.sleep(0.06)
    live = Worker(r, "live", s)
    while await live.step():
        pass
    assert int(await r.hget(APPLIES, job.id)) == applies
    assert int(await r.get(TOTAL)) == job.amount * applies
