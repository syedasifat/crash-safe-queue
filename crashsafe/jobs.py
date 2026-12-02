import random
from dataclasses import dataclass

from redis.asyncio import Redis

from crashsafe.streams import STREAM


@dataclass(frozen=True)
class Job:
    id: str
    amount: int
    poison: bool = False

    def to_fields(self) -> dict[str, str]:
        return {"id": self.id, "amount": str(self.amount), "poison": "1" if self.poison else "0"}

    @classmethod
    def from_fields(cls, fields: dict[str, str]) -> "Job":
        return cls(
            id=fields["id"],
            amount=int(fields["amount"]),
            poison=fields.get("poison", "0") == "1",
        )


async def produce(r: Redis, n: int, seed: int, poison_every: int = 0) -> list[Job]:
    rng = random.Random(seed)
    jobs = [
        Job(
            id=f"job-{i:06d}",
            amount=rng.randint(1, 100),
            poison=poison_every > 0 and i % poison_every == 0,
        )
        for i in range(1, n + 1)
    ]
    async with r.pipeline(transaction=False) as pipe:
        for job in jobs:
            pipe.xadd(STREAM, job.to_fields())
        await pipe.execute()
    return jobs
