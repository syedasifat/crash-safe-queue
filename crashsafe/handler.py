from typing import Any

from redis.asyncio import Redis

from crashsafe.jobs import Job
from crashsafe.streams import APPLIES, LEDGER, TOTAL

APPLY_ONCE = """
if redis.call('HSETNX', KEYS[1], ARGV[1], ARGV[2]) == 1 then
    redis.call('INCRBY', KEYS[2], ARGV[2])
    redis.call('HINCRBY', KEYS[3], ARGV[1], 1)
    return 1
end
return 0
"""

_scripts: dict[int, tuple[Redis, Any]] = {}


class PoisonError(Exception):
    pass


def _script(r: Redis) -> Any:
    key = id(r)
    cached = _scripts.get(key)
    if cached is None or cached[0] is not r:
        cached = (r, r.register_script(APPLY_ONCE))
        _scripts[key] = cached
    return cached[1]


async def apply(r: Redis, job: Job, idempotent: bool) -> bool:
    if job.poison:
        raise PoisonError(job.id)
    if idempotent:
        done = await _script(r)(keys=[LEDGER, TOTAL, APPLIES], args=[job.id, job.amount])
        return bool(done)
    async with r.pipeline(transaction=False) as pipe:
        pipe.hset(LEDGER, job.id, job.amount)
        pipe.hincrby(APPLIES, job.id, 1)
        pipe.incrby(TOTAL, job.amount)
        await pipe.execute()
    return True
