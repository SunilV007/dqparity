import json
import math
import subprocess
import sys
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal

import pytest

import dqparity
from dqparity.errors import CheckFailed, ConfigError, ConnectionFailed, DQParityError
from dqparity.model import (
    CheckResult,
    CheckSpec,
    Column,
    ColumnType,
    CutoffSpec,
    Family,
    How,
    Measure,
    Mismatch,
    NotChecked,
    Pair,
    Pairing,
    Relation,
    RunResult,
    SideSpec,
    Status,
    TableResult,
    TableSpec,
    Tolerance,
)

NOW = datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)


def column(name):
    return Column(name, ColumnType(Family.NUMBER, "int"))


def table(name, status):
    return TableResult(name, "erp: a", "b", status, [], [], [], started_at=NOW, finished_at=NOW)


def run(*tables):
    return RunResult("id", NOW, NOW, list(tables), "local", None, None, None, "0.1.0")


@pytest.mark.parametrize(
    ("statuses", "expected"),
    [
        ([], Status.PASS),
        ([Status.PASS, Status.WARN], Status.WARN),
        ([Status.ERROR, Status.WARN], Status.ERROR),
        ([Status.FAIL, Status.ERROR, Status.PASS], Status.FAIL),
    ],
)
def test_worst_status(statuses, expected):
    assert Status.worst(iter(statuses)) is expected


def test_pair_fields():
    pair = Pair("a", column("a"), column("A"), How(Family.NUMBER))
    assert pair.source_field == (pair.source, pair.how)
    assert pair.target_field.column.name == "A"


def test_pairing_find_prefers_source_names_and_ignores_case():
    first = Pair("x", column("x"), column("y"), How(Family.NUMBER))
    second = Pair("y", column("y"), column("z"), How(Family.NUMBER))
    pairing = Pairing((first, second), (), (), ())
    assert pairing.find("Y") is second
    assert pairing.find("Z") is second
    assert pairing.find("nothing") is None


@pytest.mark.parametrize(
    ("tolerance", "source", "target", "allowed"),
    [
        (Tolerance(), None, None, True),
        (Tolerance(absolute=Decimal(10)), None, 0, False),
        (Tolerance(absolute=Decimal(10)), 0, None, False),
        (Tolerance(), 0.1, Decimal("0.1"), True),
        (Tolerance(absolute=Decimal("0.01")), 1.0, 1.01, True),
        (Tolerance(absolute=Decimal("0.01")), 1.0, 1.0101, False),
        (Tolerance(percent=Decimal("0.5")), -200, -201, True),
        (Tolerance(percent=Decimal("0.5")), 200, 202, False),
        (Tolerance(), Decimal(10**37), Decimal(10**37 + 1), False),
        (Tolerance(), math.inf, math.inf, True),
        (Tolerance(absolute=Decimal(1)), math.inf, -math.inf, False),
        (Tolerance(), math.nan, math.nan, True),
        (Tolerance(), math.nan, 1.0, False),
    ],
)
def test_tolerance_allows(tolerance, source, target, allowed):
    assert tolerance.allows(source, target) is allowed


@pytest.mark.parametrize(
    ("tolerance", "text"),
    [
        (Tolerance(), "0"),
        (Tolerance(absolute=Decimal("0.010")), "0.01"),
        (Tolerance(absolute=Decimal("100")), "100"),
        (Tolerance(percent=Decimal("0.5")), "0.5%"),
    ],
)
def test_tolerance_text(tolerance, text):
    assert str(tolerance) == text


def test_table_spec_accepts_keywords_and_has_defaults():
    side = SideSpec(Relation(table=("a",)))
    spec = TableSpec(name="a", source=side, target=side, checks=(CheckSpec("schema"),))
    assert spec.rename == {} and spec.ignore == frozenset()
    assert spec.recheck_wait == timedelta(seconds=10)
    assert CutoffSpec("a", "b", at=date(2026, 1, 1)).lag is None


@pytest.mark.parametrize(
    ("statuses", "status", "passed"),
    [([], Status.PASS, True), ([Status.WARN], Status.WARN, True), ([Status.ERROR], Status.ERROR, False)],
)
def test_run_status(statuses, status, passed):
    result = run(*(table(f"t{i}", value) for i, value in enumerate(statuses)))
    assert result.status is status
    assert result.passed is passed


def test_raise_if_failed_names_the_tables():
    result = run(table("good", Status.PASS), table("bad", Status.FAIL), table("broken", Status.ERROR))
    with pytest.raises(CheckFailed, match=r"2 of 3 tables didn't pass: bad, broken\.") as raised:
        result.raise_if_failed()
    assert raised.value.result is result
    run(table("good", Status.WARN)).raise_if_failed()


def test_to_dict_is_json_safe():
    first = table("orders", Status.FAIL)
    first.checks.append(
        CheckResult("totals", Status.FAIL, "x", [Measure("sum", Status.FAIL, source_value="1")], seconds=1.5)
    )
    first.mismatches.append(Mismatch("different", {"id": "1"}, "amount"))
    first.not_compared.append(("shape", "geography can't be compared"))
    data = json.loads(json.dumps(run(first).to_dict(), allow_nan=False))
    assert data["status"] == "fail" and data["passed"] is False
    assert data["started_at"] == "2026-01-02T03:04:05+00:00"
    assert data["tables"][0]["checks"][0]["measures"][0]["status"] == "fail"
    assert data["tables"][0]["not_compared"] == [["shape", "geography can't be compared"]]


def test_show_and_html_use_report(monkeypatch, capsys):
    report = type(sys)("dqparity.report")
    report.__dict__.update(
        to_text=lambda result: f"text {result.run_id}", to_html=lambda result: "<p></p>", safe_print=print
    )
    monkeypatch.setitem(sys.modules, "dqparity.report", report)
    monkeypatch.setattr(dqparity, "report", report, raising=False)
    result = run()
    result.show()
    assert capsys.readouterr().out == "text id\n"
    assert result._repr_html_() == "<p></p>"


def test_errors():
    for kind in (ConfigError, ConnectionFailed, CheckFailed):
        assert issubclass(kind, DQParityError)
    assert CheckFailed("no").result is None


def test_import_is_light():
    code = (
        "import sys, dqparity\n"
        "bad = {'pyspark', 'pyodbc', 'dqparity.runner', 'dqparity.drafting'} & set(sys.modules)\n"
        "assert not bad, bad\n"
        "assert dqparity.__version__\n"
    )
    subprocess.run([sys.executable, "-c", code], check=True)


@pytest.mark.parametrize("first", ["pass", "import dqparity.drafting, dqparity.runner"])
def test_draft_and_run_are_the_functions(first):
    code = (
        "import sys, types, dqparity\n"
        f"{first}\n"
        "from dqparity import draft, run\n"
        "assert isinstance(draft, types.FunctionType) and isinstance(run, types.FunctionType)\n"
        "assert dqparity.draft is draft and draft.__module__ == 'dqparity.drafting'\n"
        "assert 'pyspark' not in sys.modules\n"
    )
    subprocess.run([sys.executable, "-c", code], check=True)


def test_unknown_attribute():
    with pytest.raises(AttributeError, match="nothing"):
        _ = dqparity.nothing


@pytest.mark.parametrize(
    ("statuses", "items", "status"),
    [
        ((Status.PASS,), [("source", False)], Status.WARN),
        ((Status.PASS,), [("source", True), ("target", True)], Status.PASS),
        ((Status.FAIL,), [("source", False)], Status.FAIL),
        ((), [("source", False)], Status.WARN),
    ],
)
def test_a_forgotten_source_table_is_a_warning(statuses, items, status):
    result = run(*(table(f"t{number}", item) for number, item in enumerate(statuses)))
    result.not_checked = [NotChecked("a", side, "why", expected) for side, expected in items]

    assert result.status is status


def test_the_map_functions_are_exported():
    assert dqparity.map_tables.__name__ == "map_tables" and dqparity.load_map.__name__ == "load_map"
    assert dqparity.TableMap.__name__ == "TableMap" and dqparity.NotChecked is NotChecked
