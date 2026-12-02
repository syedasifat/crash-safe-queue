from datetime import UTC, datetime

import pytest

from bench.chaos import RunResult, replace_readme_table, results_md
from bench.scenarios import SCENARIOS


def _result(**overrides) -> RunResult:
    values = {
        "lost": 0,
        "duplicates": 0,
        "poison_deliveries": 0,
        "stream_length": 0,
        "used_memory": 1_048_576,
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
    md_row = next(line for line in md.splitlines() if line.startswith("| 1 |"))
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
