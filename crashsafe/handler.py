from redis.asyncio import Redis

from crashsafe.jobs import Job
from crashsafe.streams import APPLIES, LEDGER, TOTAL


class PoisonError(Exception):
    pass


async def apply(r: Redis, job: Job, idempotent: bool) -> bool:
    if job.poison:
        raise PoisonError(job.id)
    async with r.pipeline(transaction=False) as pipe:
        pipe.hset(LEDGER, job.id, job.amount)
        pipe.hincrby(APPLIES, job.id, 1)
        pipe.incrby(TOTAL, job.amount)
        await pipe.execute()
    return True
