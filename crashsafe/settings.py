import os
from dataclasses import dataclass


def _flag(name: str) -> bool:
    return os.environ.get(name, "0").strip().lower() in {"1", "true", "yes", "on"}


@dataclass(frozen=True)
class Settings:
    redis_url: str = "redis://localhost:56379/0"
    fix_reclaim: bool = False
    fix_dead_letter: bool = False
    fix_idempotent: bool = False
    fix_trim: bool = False
    reclaim_idle_ms: int = 1000
    max_deliveries: int = 3
    work_ms: int = 2
    batch: int = 10

    def __post_init__(self) -> None:
        if self.reclaim_idle_ms <= 4 * self.batch * self.work_ms:
            raise ValueError("reclaim_idle_ms must be greater than 4 * batch * work_ms")

    @classmethod
    def from_env(cls) -> "Settings":
        defaults = cls()
        return cls(
            redis_url=os.environ.get("REDIS_URL", defaults.redis_url),
            fix_reclaim=_flag("FIX_RECLAIM"),
            fix_dead_letter=_flag("FIX_DEAD_LETTER"),
            fix_idempotent=_flag("FIX_IDEMPOTENT"),
            fix_trim=_flag("FIX_TRIM"),
            reclaim_idle_ms=int(os.environ.get("RECLAIM_IDLE_MS", defaults.reclaim_idle_ms)),
            max_deliveries=int(os.environ.get("MAX_DELIVERIES", defaults.max_deliveries)),
            work_ms=int(os.environ.get("WORK_MS", defaults.work_ms)),
        )
