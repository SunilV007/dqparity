"""Tests for the text and HTML summaries."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from html.parser import HTMLParser
from io import BytesIO, TextIOWrapper
from typing import Any

import pytest

from dqparity import report
from dqparity.model import CheckResult, Measure, Mismatch, RunResult, Status, TableResult

STARTED = datetime(2026, 12, 24, 18, 0, 0, tzinfo=UTC)


def table(name, status=Status.PASS, **options):
    values: dict[str, Any] = {
        "checks": [CheckResult("row_count", status, "10 rows on both sides")],
        "mismatches": [],
        "not_compared": [],
    } | options
    return TableResult(
        name,
        f"erp: sales.{name}",
        f"sales.{name}",
        status,
        started_at=STARTED,
        finished_at=STARTED + timedelta(seconds=2.5),
        **values,
    )


def run(*tables, saved_to=None):
    return RunResult("id", STARTED, STARTED, list(tables), "local", None, None, None, "0.1.0", saved_to)


def test_header_and_failed_tables_first():
    text = report.to_text(run(table("a"), table("b", Status.WARN), table("c", Status.FAIL), table("d", Status.ERROR)))

    assert text.splitlines()[0] == "dqparity 0.1.0 | 2026-12-24 18:00:00 UTC | 4 tables, 2 failed, 1 with warnings"
    positions = [text.index(line) for line in ("FAIL   c", "ERROR  d", "WARN   b", "PASS   a")]
    assert positions == sorted(positions)


def test_header_leaves_out_warnings_when_there_are_none():
    text = report.to_text(run(table("a"), table("b", Status.FAIL)))

    assert text.splitlines()[0].endswith("| 2 tables, 1 failed")


def test_table_details():
    result = table(
        "orders",
        Status.FAIL,
        cutoff="updated_at before 2026-12-24 17:45:00",
        rechecked=True,
        not_compared=[("shape", "geography can't be compared")],
    )

    text = report.to_text(run(result, saved_to="dq.dqparity_"))

    assert "FAIL   orders  2.5 s (checked again)" in text
    assert "  erp: sales.orders -> sales.orders" in text
    assert "  cut-off: updated_at before 2026-12-24 17:45:00" in text
    assert "  row_count   fail   10 rows on both sides" in text
    assert "not compared: shape (geography can't be compared)" in text
    assert text.endswith("Results saved to dq.dqparity_runs, _checks, _measures and _mismatches")


def test_at_most_five_mismatches_are_listed():
    mismatches = [Mismatch("missing_in_target", {"id": str(number)}) for number in range(100)]

    text = report.to_text(run(table("orders", Status.FAIL, mismatches=mismatches)))

    assert text.count("missing in target") == 5
    assert "and 95 more" in text


@pytest.mark.parametrize(("saved_to", "where"), [("dq.dqparity_", " in dq.dqparity_mismatches"), (None, "")])
def test_unlisted_differences_say_where_they_are(saved_to, where):
    mismatches = [Mismatch("missing_in_target", {"id": str(number)}) for number in range(100)]
    result = run(table("orders", Status.FAIL, mismatches=mismatches), saved_to=saved_to)

    assert f"    and 95 more{where}\n" in report.to_text(result) + "\n"
    assert f"<li>and 95 more{where}</li>" in report.to_html(result)


def test_a_prefix_without_an_underscore_names_every_table_in_full():
    text = report.to_text(run(table("a"), saved_to="dq.lp"))

    assert text.endswith("Results saved to dq.lpruns, dq.lpchecks, dq.lpmeasures and dq.lpmismatches")


@pytest.mark.parametrize(
    ("mismatch", "line"),
    [
        (
            Mismatch("different", {"order_id": "4242"}, "amount", "number", "number", "0.01 higher in target"),
            "changed  order_id=4242  amount: 0.01 higher in target",
        ),
        (
            Mismatch(
                "different",
                {"order_id": "8"},
                "customer_note",
                "text, 14 characters",
                "text, 12 characters",
                "cut off after 12 characters",
            ),
            "changed  order_id=8  customer_note: cut off after 12 characters "
            "(source text, 14 characters; target text, 12 characters)",
        ),
        (
            Mismatch("different", {"id": "1"}, reason="changed while being read"),
            "changed  id=1  changed while being read",
        ),
    ],
)
def test_a_changed_row_puts_the_reason_first(mismatch, line):
    result = run(table("orders", Status.FAIL, mismatches=[mismatch]))
    text = " ".join(report.to_text(result).split())

    assert " ".join(line.split()) in text
    assert ("(source" in text) == ("(source" in line)
    assert line in report.to_html(result)


def test_a_changed_value_shows_both_sides():
    mismatch = Mismatch("different", {"id": "1"}, "city", "Z\u00fcrich", None, "empty in target")

    text = report.to_text(run(table("orders", Status.FAIL, mismatches=[mismatch])))

    assert "changed  id=1  city: empty in target (source Z\u00fcrich; target NULL)" in text


@pytest.mark.parametrize(
    ("kind", "words"),
    [
        ("missing_in_target", "missing in target"),
        ("extra_in_target", "extra in target"),
        ("duplicate_in_target", "duplicate in target"),
    ],
)
def test_kinds_of_mismatch_are_words(kind, words):
    text = report.to_text(run(table("orders", Status.FAIL, mismatches=[Mismatch(kind, {"id": "1"})])))

    assert f"    {words}  id=1" in text and kind not in text


def test_text_keeps_every_language_escapes_control_characters_and_wraps():
    check = CheckResult("totals", Status.FAIL, "caf\u00e9 \u2013 " + "a long message " * 20 + "\nnext\tline")
    mismatch = Mismatch("different", {"id": "1"}, "note", "two\nlines\u2028\x07", "x" * 300)
    name = "\u0c35\u0c3f\u0c2f \u8ba2\u5355"

    text = report.to_text(run(table(name, Status.FAIL, checks=[check], mismatches=[mismatch])))

    assert name in text and "caf\u00e9 \u2013" in text
    assert all(character.isprintable() for line in text.split("\n") for character in line)
    assert "\\u2028\\x07" in text
    assert max(map(len, text.split("\n"))) <= 110
    assert "two\\nlines" in text


def passing(name, rows):
    measure = Measure("rows", Status.PASS, source_value=rows, target_value=rows)
    return table(name, checks=[CheckResult("row_count", Status.PASS, "same", [measure])])


def test_many_tables_give_each_passing_one_a_single_line():
    tables = [passing(f"t{number}", "1200") for number in range(19)]
    tables += [table("plain"), table("warned", Status.WARN), table("broken", Status.FAIL)]

    lines = report.to_text(run(*tables)).splitlines()

    assert "PASS   t0  1,200 rows  2.5 s" in lines and "PASS   plain  2.5 s" in lines
    assert lines[-1] == "PASS   plain  2.5 s" and lines[-2].startswith("PASS   t18")
    assert [line for line in lines if " -> " in line] == [
        "  erp: sales.broken -> sales.broken",
        "  erp: sales.warned -> sales.warned",
    ]


def test_twenty_tables_are_all_shown_in_full():
    text = report.to_text(run(*[passing(f"t{number}", "1") for number in range(20)]))

    assert text.count(" -> ") == 20 and "1 row  " in text


@pytest.mark.parametrize(("encoding", "printed"), [("cp1252", "Z\u00fcrich \\u8ba2"), ("utf-8", "Z\u00fcrich \u8ba2")])
def test_printing_escapes_what_the_output_cannot_encode(monkeypatch, encoding, printed):
    output = TextIOWrapper(BytesIO(), encoding=encoding)
    monkeypatch.setattr("sys.stdout", output)

    report.safe_print("Z\u00fcrich \u8ba2")

    output.seek(0)
    assert output.read().strip() == printed


class Tags(HTMLParser):
    def __init__(self):
        super().__init__()
        self.tags: list[str] = []
        self.styles: list[str] = []

    def handle_starttag(self, tag, attrs):
        self.tags.append(tag)
        self.styles += [value for name, value in attrs if name == "style"]


def test_html_escapes_everything():
    evil = "<script>x</script>"
    result = table(
        evil,
        Status.FAIL,
        checks=[CheckResult(evil, Status.FAIL, evil)],
        mismatches=[Mismatch("different", {evil: evil}, evil, evil, evil, evil)],
        not_compared=[(evil, evil)],
        cutoff=evil,
    )

    page = report.to_html(run(result, saved_to=evil))

    assert "<script>" not in page
    assert "&lt;script&gt;" in page


def test_html_uses_the_theme_and_folds_details():
    mismatches = [Mismatch("missing_in_target", {"id": str(number)}) for number in range(7)]

    page = report.to_html(run(table("a"), table("b", Status.FAIL, mismatches=mismatches)))

    tags = Tags()
    tags.feed(page)
    assert tags.tags.count("table") == 1 and tags.tags.count("details") == 2
    assert "style" not in tags.tags and "link" not in tags.tags
    assert all("background:#" not in style for style in tags.styles)
    assert "<details open><summary>1 check, 7 listed differences</summary>" in page
    assert "<details><summary>1 check</summary>" in page
    assert "and 2 more" in page and ">FAIL</strong>" in page
