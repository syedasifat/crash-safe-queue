import asyncio
import os
import signal

import redis.asyncio as aioredis

from crashsafe.settings import Settings
from crashsafe.worker import Worker


async def main() -> None:
    settings = Settings.from_env()
    name = os.environ.get("WORKER_NAME", f"worker-{os.getpid()}")
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    loop.add_signal_handler(signal.SIGTERM, stop.set)
    loop.add_signal_handler(signal.SIGINT, stop.set)
    r = aioredis.from_url(settings.redis_url, decode_responses=True)
    try:
        await Worker(r, name, settings).run(stop)
    finally:
        await r.aclose()


if __name__ == "__main__":
    asyncio.run(main())
