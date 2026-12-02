from typing import Literal

from redis.asyncio import Redis

from crashsafe.settings import Settings
from crashsafe.worker import SimulatedCrash, Worker


async def crash_one(
    r: Redis, settings: Settings, crash_at: Literal["before_apply", "after_apply"]
) -> None:
    dead = Worker(r, "dead", settings, crash_at=crash_at)
    try:
        await dead.step()
    except SimulatedCrash:
        return
    raise AssertionError("the worker did not crash")
