import os

import pytest
import redis.asyncio as aioredis

TEST_REDIS_URL = os.environ.get("TEST_REDIS_URL", "redis://localhost:56379/15")


@pytest.fixture
async def r():
    client = aioredis.from_url(TEST_REDIS_URL, decode_responses=True)
    await client.flushdb()
    try:
        yield client
    finally:
        await client.aclose()
