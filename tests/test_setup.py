import pytest

from crashsafe.settings import Settings
from crashsafe.streams import GROUP, STREAM, ensure_group


def test_from_env_reads_switches(monkeypatch):
    monkeypatch.setenv("FIX_RECLAIM", "1")
    monkeypatch.setenv("FIX_TRIM", "0")
    s = Settings.from_env()
    assert s.fix_reclaim is True and s.fix_trim is False and s.fix_dead_letter is False


def test_reclaim_idle_must_exceed_work_time():
    with pytest.raises(ValueError, match="reclaim_idle_ms"):
        Settings(reclaim_idle_ms=80, work_ms=2, batch=10)
    with pytest.raises(ValueError, match="reclaim_idle_ms"):
        Settings(reclaim_idle_ms=1000, work_ms=60, batch=10)
    Settings(reclaim_idle_ms=1000, work_ms=5, batch=10)


async def test_ensure_group_twice_is_safe(r):
    await ensure_group(r)
    await ensure_group(r)
    groups = await r.xinfo_groups(STREAM)
    assert [g["name"] for g in groups] == [GROUP]
