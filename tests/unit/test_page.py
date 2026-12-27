import re
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from dqparity import page
from dqparity.errors import ConfigError
from dqparity.model import CheckResult, Measure, Mismatch, NotChecked, RunResult, Status, TableResult

START = datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)


def table(name, status, *checks, **more):
    return TableResult(
        name,
        f"Shop <MySQL>: {name}",
        f"silver.{name}",
        status,
        list(checks),
        [],
        [],
        started_at=START,
        finished_at=START,
        **more,
    )


def counted(source, target, status=Status.PASS):
    measure = Measure("rows", status, source_value=str(source), target_value=str(target))
    return CheckResult("row_count", status, "counted", [measure], tolerance="0")


def result(*tables, **more):
    end = START + timedelta(seconds=75)
    return RunResult("id-1", START, end, list(tables), "fabric", "ws", "nb", None, "0.3.0", **more)


def test_the_page_says_everything():
    bad = table(
        "orders",
        Status.FAIL,
        counted(12345, 12343, Status.FAIL),
        CheckResult(
            "totals",
            Status.FAIL,
            "amount: sum differs",
            [
                Measure("sum", Status.FAIL, "amount", "10", "11", "1"),
                Measure("max", Status.PASS, "amount", "5", "5"),
            ],
            tolerance="0.01",
        ),
        CheckResult("rows", Status.FAIL, "2 rows <differ>"),
        cutoff="updated_at before 2026",
        source_filter="id > 1",
        ignored=("loaded_at",),
        rechecked=True,
    )
    bad.mismatches = [Mismatch("missing_in_target", {"id": "<script>"})]
    bad.not_compared = [("shape", "geometry")]
    broken = table("broken", Status.ERROR, CheckResult("setup", Status.ERROR, "The table wasn't found."))
    run = result(
        table("fine", Status.PASS, counted(5, 5)),
        bad,
        broken,
        not_checked=[
            NotChecked("audit_log", "source", "no Fabric table", False),
            NotChecked("silver.calendar", "target", "no source table uses it", True),
        ],
    )

    html = page.to_page(run)

    assert html.startswith("<!DOCTYPE html>") and "http" not in html and "@import" not in html
    assert "<title>Shop &lt;MySQL&gt; to Fabric</title>" in html
    assert "1 of 4 tables matches. 1 differs, 1 couldn&#x27;t be checked, 1 wasn&#x27;t checked." in html
    for fact in ("2026-01-02 03:04:05 UTC", "1 min 15 s", "nb", "all 9"):
        assert f"<dd>{fact}</dd>" in html, fact
    assert "dqparity 0.3.0, run id-1" in html
    assert html.index("silver.orders") < html.index("silver.broken") < html.index("silver.fine")
    assert "12,345" in html and "12,343" in html and "Difference</span>-2</span>" in html
    assert "2 rows &lt;differ&gt;" in html and "id = &lt;script&gt;" in html and '<script>"' not in html
    assert html.count("<script>") == 1
    for words in (
        "audit_log",
        "silver.calendar",
        "source filter: id &gt; 1",
        "ignored columns: loaded_at",
        "totals tolerance: 0.01",
        "<td>shape</td><td>geometry</td>",
        "every row, by hash",
        "<option value='fail'>Failed</option>",
        "<th>Row</th></tr></thead><tbody><tr><td>Missing in Fabric</td>",  # no empty columns
        "<span class='differs'>10 &rarr; 11</span>",
        "prefers-color-scheme:dark",
        "@media print",
    ):
        assert words in html, words
    assert html.count(" open>") == 2  # the tables that need a look


def test_a_broken_table_shows_dashes():
    html = page.to_page(result(table("t", Status.ERROR, CheckResult("setup", Status.ERROR, "no"))))

    assert ">0<" not in html and "Rows in source</span>-" in html


def test_all_match():
    compared = CheckResult("rows", Status.PASS, "same", tolerance="0")
    both = [table(name, Status.PASS, counted(1, 1), compared) for name in ("a", "b")]

    html = page.to_page(result(*both))

    assert "2 of 2 tables match." in html and "without filters or tolerances" in html


def test_save_writes_and_replaces(tmp_path):
    path = tmp_path / "reports" / "run.HTML"
    result(table("a", Status.PASS)).save(path)
    result(table("b", Status.PASS)).save(path)

    assert "silver.b" in path.read_text(encoding="utf-8") and "silver.a" not in path.read_text(encoding="utf-8")


def test_only_html(tmp_path):
    with pytest.raises(ConfigError, match=r"ends in \.html"):
        result().save(tmp_path / "run.txt")


@pytest.mark.parametrize(
    ("checks", "said"),
    [
        ([CheckResult("setup", Status.ERROR, "login failed")], "Nothing was compared"),
        ([CheckResult("totals", Status.ERROR, "boom")], "Nothing was compared"),
        (
            [CheckResult("schema", Status.PASS, "ok"), CheckResult("totals", Status.ERROR, "boom")],
            "didn&#x27;t complete",
        ),
        ([CheckResult("schema", Status.PASS, "ok")], "the rows weren&#x27;t compared"),
    ],
)
def test_the_page_claims_only_what_completed(checks, said):
    html = page.to_page(result(table("a", checks[-1].status, *checks)))

    assert said in html and "Every column and row" not in html
    assert "every row" not in html.split("What was compared")[1]


def test_no_table_claims_nothing():
    assert "Every column and row" not in page.to_page(result())


def line_of(html, metric):
    return html.split(f"<code>{metric}</code></td>")[1].split("</tr>")[0]


def test_each_metric_counts_its_tables():
    totals = [
        Measure("sum", Status.FAIL, "amount", "10", "11", "1"),
        Measure("nulls", Status.PASS, "amount", "0", "0"),
        Measure("nulls", Status.WARN, "note", "0", "1", "1"),
    ]
    good = table("a", Status.PASS, counted(1, 1))
    bad = table("b", Status.FAIL, counted(1, 1), CheckResult("totals", Status.FAIL, "amount: sum", totals))
    broken = table("c", Status.ERROR, CheckResult("setup", Status.ERROR, "no such table"))
    for item in (good, bad, broken):
        item.metrics = ("row_count", "nulls", "sum", "max")
    good.metrics = ("row_count",)

    html = page.to_page(result(good, bad, broken))

    assert "4 of 9" in html and "Not chosen" in line_of(html, "schema") and "Not chosen" in line_of(html, "rows")
    assert "Error" in line_of(html, "row_count") and ">2</td>" in line_of(html, "row_count")
    assert "Failed" in line_of(html, "sum")
    # The worst column decides, and a metric that no column of a table has isn't counted there.
    assert line_of(html, "nulls").count(">1</td>") == 2 and line_of(html, "max").count(">1</td>") == 1
    assert "not validated: schema, duplicates, min, text_length, rows" in html


def test_totals_that_are_hidden_or_match():
    totals = [
        Measure("min", Status.PASS, "amount", "number", "number"),
        Measure("max", Status.FAIL, "amount", "number", "number", "-2.5"),
        Measure("sum", Status.PASS, "tax", "1234.50", "1234.50"),
        Measure("column", Status.ERROR, "odd", message="the sum is too large"),
    ]
    html = page.to_page(result(table("t", Status.FAIL, CheckResult("totals", Status.FAIL, "amount", totals))))

    assert ">same</td>" in html and "differs by -2.5" in html and "number &rarr; number" not in html
    assert "Totals that match, 1 column<" in html and "1,234.50" in html and "the sum is too large" in html


def test_schema_problems_name_the_column_once():
    problems = [
        Measure("column", Status.FAIL, "email", "varchar(255)", message="email is missing in target"),
        Measure("type", Status.WARN, "code", "int", "string", message="code: source int is stored as string"),
    ]
    html = page.to_page(result(table("t", Status.FAIL, CheckResult("schema", Status.FAIL, "2 problems", problems))))

    assert "<td>email</td><td>varchar(255)</td><td>-</td><td>Is missing in target</td>" in html
    assert "<td>code</td><td>int</td><td>string</td><td>Source int is stored as string</td>" in html


def test_the_logo_is_the_file_in_docs():
    drawing = (Path(__file__).parents[2] / "docs/logo/logo.svg").read_text(encoding="utf-8")
    paths = re.findall(r"<path d=.([^'\"]+)", drawing)

    assert len(paths) == 2 and all(path in page.to_page(result()) for path in paths)
