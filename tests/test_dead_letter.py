import asyncio

from crashsafe.jobs import produce
from crashsafe.settings import Settings
from crashsafe.streams import DEAD, GROUP, STREAM, ensure_group
from crashsafe.worker import Worker


async def drain_with_reclaims(r, s, rounds):
    w = Worker(r, "w1", s)
    for _ in range(rounds):
        await w.step()
        await asyncio.sleep(0.06)


async def test_poison_moves_to_dead_letter(r):
    s = Settings(
        fix_reclaim=True, fix_dead_letter=True, reclaim_idle_ms=50, work_ms=1, max_deliveries=3
    )
    await ensure_group(r)
    await produce(r, 5, seed=1, poison_every=5)
    await drain_with_reclaims(r, s, rounds=6)
    dead = await r.xrange(DEAD)
    assert len(dead) == 1
    fields = dead[0][1]
    assert fields["id"] == "job-000005" and fields["poison"] == "1"
    assert int(fields["deliveries"]) > 3 and fields["error"]
    assert (await r.xpending(STREAM, GROUP))["pending"] == 0


async def test_without_fix_poison_is_retried_forever(r):
    s = Settings(fix_reclaim=True, reclaim_idle_ms=50, work_ms=1, max_deliveries=3)
    await ensure_group(r)
    await produce(r, 5, seed=1, poison_every=5)
    await drain_with_reclaims(r, s, rounds=6)
    assert await r.xlen(DEAD) == 0
    pending = await r.xpending_range(STREAM, GROUP, "-", "+", 10)
    assert pending[0]["times_delivered"] >= 5
