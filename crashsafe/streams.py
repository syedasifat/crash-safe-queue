from redis.asyncio import Redis
from redis.exceptions import ResponseError

STREAM = "jobs"
GROUP = "workers"
DEAD = "jobs:dead"
LEDGER = "ledger"  # hash: job id -> amount
APPLIES = "applies"  # hash: job id -> apply count
TOTAL = "total"  # int
RECLAIMED = "reclaimed"  # int: entries taken over with XAUTOCLAIM


async def ensure_group(r: Redis) -> None:
    try:
        await r.xgroup_create(STREAM, GROUP, id="0", mkstream=True)
    except ResponseError as exc:
        if "BUSYGROUP" not in str(exc):
            raise
