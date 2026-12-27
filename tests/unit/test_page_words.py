"""The words of the report page that depend on what was run and where."""

from __future__ import annotations

from datetime import UTC, datetime

from dqparity.model import CheckResult, Measure, Mismatch, RunResult, Status, TableResult
from dqparity.page import to_page

NOW = datetime(2026, 12, 27, tzinfo=UTC)


def run_of(platform, *, transformed):
    measure = Measure("rows", Status.FAIL, source_value="80", target_value="85", difference="5")
    table = TableResult(
        name="silver.c",
        source="bronze.c",
        target="silver.c",
        status=Status.FAIL,
        checks=[CheckResult("row_count", Status.FAIL, "85 rows", [measure])],
        mismatches=[Mismatch("extra_in_target", {"id": "1"}, reason='should have been removed by the filter "a<b"')],
        not_compared=[],
        started_at=NOW,
        finished_at=NOW,
        transformed=transformed,
        rows_in=100 if transformed else None,
        removed=(('the filter "a<b"', 20), ("nothing", 0)) if transformed else (),
    )
    return RunResult("r", NOW, NOW, [table], platform, None, None, None, "0.5.0")


def test_a_transformation_on_databricks():
    page = to_page(run_of("databricks", transformed=True))
    for text in (
        "<h1>Transformations in Databricks</h1>",
        "Rows expected",
        "Only in Databricks",
        "<b>silver.c</b><span>from bronze.c</span>",
        "Removed by the filter &quot;a&lt;b&quot;</td><td class=number>-20",
        "Difference</td><td class=number>+5",
    ):
        assert text in page, text
    assert "Fabric" not in page and "Rows in source" not in page


def test_a_load_keeps_its_words():
    page = to_page(run_of("fabric", transformed=False))
    assert "<h1>Source to Fabric</h1>" in page and "Rows in source" in page and "Only in Fabric" in page
    assert "<b>bronze.c</b><span>silver.c</span>" in page
    assert "Where the rows went" not in page and "Rows expected" not in page
