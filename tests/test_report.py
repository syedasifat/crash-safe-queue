from datetime import UTC, datetime

import pytest

from bench.chaos import RunResult, _env, replace_readme_table, results_md
from bench.scenarios import SCENARIOS, Scenario


def _result(**overrides) -> RunResult:
    values = {
        "lost": 0,
        "dead_good": 0,
        "duplicates": 0,
        "poison_deliveries": 0,
        "stream_length": 0,
        "stream_memory": 2_048,
        "used_memory": 1_048_576,
        "reclaimed": 0,
        "seconds": 12.5,
        "timed_out": False,
    }
    values.update(overrides)
    return RunResult(**values)


def _rows():
    off = _result(lost=37, seconds=60.0, timed_out=True)
    on = _result()
    return [(SCENARIOS[0], off, on)]


def test_replace_readme_table_rewrites_only_the_marked_block():
    readme = (
        "# Title\n\nIntro text.\n\n"
        "<!-- results:start -->\nold table\n<!-- results:end -->\n\n"
        "## After\n\nMore text.\n"
    )
    out = replace_readme_table(readme, _rows())
    before, rest = out.split("<!-- results:start -->")
    block, after = rest.split("<!-- results:end -->")
    assert before == "# Title\n\nIntro text.\n\n"
    assert after == "\n\n## After\n\nMore text.\n"
    assert "old table" not in block
    assert "| 1 |" in block


def test_replace_readme_table_raises_without_markers():
    with pytest.raises(ValueError, match="markers"):
        replace_readme_table("# Title\n\nNo table here.\n", _rows())


def test_timed_out_result_shows_timed_out_in_the_row():
    readme = "<!-- results:start -->\n<!-- results:end -->\n"
    table_row = next(
        line for line in replace_readme_table(readme, _rows()).splitlines() if "| 1 |" in line
    )
    assert "37 (timed out)" in table_row
    md = results_md(_rows(), machine="test machine", now=datetime(2026, 12, 2, tzinfo=UTC))
    md_row = next(line for line in md.splitlines() if line.startswith("| 1 | A worker"))
    assert "37 (timed out)" in md_row
    assert "test machine" in md


def test_scenarios_match_the_spec():
    assert [s.switch for s in SCENARIOS] == [
        "FIX_RECLAIM",
        "FIX_DEAD_LETTER",
        "FIX_IDEMPOTENT",
        "FIX_TRIM",
    ]
    assert [s.measure for s in SCENARIOS] == [
        "lost",
        "poison_deliveries",
        "duplicates",
        "stream_length",
    ]
    assert all(s.base.get("FIX_RECLAIM") == "1" for s in SCENARIOS[1:])
    assert SCENARIOS[1].poison_every == 100


def test_env_precedence_is_defaults_then_base_then_switch(monkeypatch):
    monkeypatch.setenv("FIX_TRIM", "1")
    s = Scenario(
        key="x",
        problem="p",
        fix="f",
        switch="FIX_RECLAIM",
        base={"FIX_RECLAIM": "1", "WORK_MS": "1"},
    )
    off = _env(s, fix_on=False)
    assert off["FIX_RECLAIM"] == "0"
    assert off["WORK_MS"] == "1"
    assert off["RECLAIM_IDLE_MS"] == "1000"
    assert off["FIX_TRIM"] == "0"
    assert _env(s, fix_on=True)["FIX_RECLAIM"] == "1"
    plain = Scenario(key="y", problem="p", fix="f", switch="FIX_TRIM")
    assert _env(plain, fix_on=True)["WORK_MS"] == "5"


def test_stream_scenario_headline_is_stream_memory():
    s = SCENARIOS[3]
    off = _result(stream_length=20_000, stream_memory=524_288)
    on = _result(stream_length=1, stream_memory=1_024)
    readme = "<!-- results:start -->\n<!-- results:end -->\n"
    row = next(
        line
        for line in replace_readme_table(readme, [(s, off, on)]).splitlines()
        if "| 4 |" in line
    )
    assert "512.0 KiB stream memory (20,000 entries)" in row
    assert "1.0 KiB stream memory (1 entry)" in row


def test_results_md_reads_work_ms_and_jobs_from_the_scenarios():
    rows = [(s, _result(reclaimed=12), _result(reclaimed=34)) for s in SCENARIOS]
    md = results_md(rows, machine="m", now=datetime(2026, 12, 2, tzinfo=UTC))
    assert "| 4 | 20,000 | 1 |" in md
    assert "| 1 | 5,000 | 5 |" in md
    assert "12 / 34" in md
    assert "the part that comes from the stream" not in md
