from bench.chaos import _done, _measure
from crashsafe.jobs import produce
from crashsafe.streams import DEAD, GROUP, LEDGER, STREAM, ensure_group


async def _deliver_all(r):
    return await r.xreadgroup(GROUP, "c", {STREAM: ">"}, count=100)


async def test_run_is_done_when_a_good_job_is_dead_lettered(r):
    await ensure_group(r)
    jobs = await produce(r, 2, seed=1)
    resp = await _deliver_all(r)
    (first_id, first), (second_id, second) = resp[0][1]
    await r.hset(LEDGER, first["id"], first["amount"])
    await r.xack(STREAM, GROUP, first_id)
    assert not await _done(r)
    await r.xadd(DEAD, {**second, "deliveries": 4, "error": "max deliveries"})
    await r.xack(STREAM, GROUP, second_id)
    assert await _done(r)
    result = await _measure(r, {j.id for j in jobs}, 1.0, False)
    assert result.lost == 0
    assert result.dead_good == 1


async def test_run_is_not_done_while_entries_are_undelivered(r):
    await ensure_group(r)
    jobs = await produce(r, 1, seed=1)
    assert not await _done(r)
    result = await _measure(r, {j.id for j in jobs}, 1.0, False)
    assert result.lost == 1
    assert result.dead_good == 0
