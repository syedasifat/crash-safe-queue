from crashsafe.jobs import produce
from crashsafe.settings import Settings
from crashsafe.streams import GROUP, LEDGER, STREAM, TOTAL, ensure_group
from crashsafe.worker import Worker


async def test_worker_handles_all_jobs_and_acks(r):
    await ensure_group(r)
    jobs = await produce(r, 25, seed=1)
    w = Worker(r, "w1", Settings())
    while await w.step():
        pass
    assert await r.hlen(LEDGER) == 25
    assert int(await r.get(TOTAL)) == sum(j.amount for j in jobs)
    assert (await r.xpending(STREAM, GROUP))["pending"] == 0


async def test_step_on_empty_stream_returns_zero(r):
    await ensure_group(r)
    assert await Worker(r, "w1", Settings()).step() == 0


async def test_poison_job_stays_pending(r):
    await ensure_group(r)
    await produce(r, 10, seed=1, poison_every=5)
    w = Worker(r, "w1", Settings())
    while await w.step():
        pass
    assert await r.hlen(LEDGER) == 8
    assert (await r.xpending(STREAM, GROUP))["pending"] == 2
