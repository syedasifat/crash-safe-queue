from dataclasses import dataclass, field


@dataclass(frozen=True)
class Scenario:
    key: str
    problem: str
    fix: str
    switch: str
    base: dict[str, str] = field(default_factory=dict)
    jobs: int = 5_000
    poison_every: int = 0
    measure: str = "lost"


SCENARIOS: list[Scenario] = [
    Scenario(
        key="1",
        problem="A worker dies in the middle of a job",
        fix="Reclaim idle entries with XAUTOCLAIM",
        switch="FIX_RECLAIM",
        measure="lost",
    ),
    Scenario(
        key="2",
        problem="A job always fails (poison)",
        fix="Dead-letter on the 4th delivery (MAX_DELIVERIES=3)",
        switch="FIX_DEAD_LETTER",
        base={"FIX_RECLAIM": "1"},
        poison_every=100,
        measure="poison_deliveries",
    ),
    Scenario(
        key="3",
        problem="A job is applied twice after a reclaim",
        fix="Atomic apply that skips a known job id",
        switch="FIX_IDEMPOTENT",
        base={"FIX_RECLAIM": "1"},
        measure="duplicates",
    ),
    Scenario(
        key="4",
        problem="The stream is never trimmed",
        fix="XTRIM MINID below the oldest pending id",
        switch="FIX_TRIM",
        base={"FIX_RECLAIM": "1", "WORK_MS": "1"},
        jobs=20_000,
        measure="stream_length",
    ),
]
