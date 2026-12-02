from crashsafe.jobs import produce
from crashsafe.settings import Settings
from crashsafe.streams import STREAM, ensure_group
from crashsafe.worker import Worker, trim


async def test_trim_keeps_pending_entries(r):
    await ensure_group(r)
    await produce(r, 20, seed=1, poison_every=10)
    w = Worker(r, "w1", Settings())
    while await w.step():
        pass
    deleted = await trim(r)
    left = [fields["id"] for _, fields in await r.xrange(STREAM)]
    assert "job-000010" in left and "job-000020" in left
    assert deleted >= 9


async def test_stream_stays_short_with_fix(r):
    await ensure_group(r)
    await produce(r, 500, seed=1)
    w = Worker(r, "w1", Settings(fix_trim=True))
    while await w.step():
        pass
    assert await r.xlen(STREAM) < 100


async def test_trim_keeps_undelivered_entries(r):
    await ensure_group(r)
    await produce(r, 10, seed=1)
    w = Worker(r, "w1", Settings(batch=4))
    assert await w.step() == 4
    deleted = await trim(r)
    left = [fields["id"] for _, fields in await r.xrange(STREAM)]
    assert deleted == 4
    assert await r.xlen(STREAM) == 6
    assert left == [f"job-{i:06d}" for i in range(5, 11)]


async def test_trim_deletes_nothing_when_nothing_delivered(r):
    await ensure_group(r)
    await produce(r, 5, seed=1)
    assert await trim(r) == 0
    assert await r.xlen(STREAM) == 5
