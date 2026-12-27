"""Tests for the runner, with fake sides and fake data reads."""

from __future__ import annotations

import copy
import logging
import threading
import traceback
from dataclasses import replace
from datetime import UTC, date, datetime, timedelta, timezone
from decimal import Decimal
from typing import Any
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import pytest

from dqparity import checks, report, runner
from dqparity.errors import CheckFailed, ConfigError, ConnectionFailed, DQParityError, LoginFailed
from dqparity.model import (
    CheckResult,
    CheckSpec,
    Column,
    ColumnType,
    ConnectionSpec,
    CutoffSpec,
    Family,
    Mismatch,
    Relation,
    Settings,
    SideSpec,
    Status,
    TableSpec,
)

NUMBER = ColumnType(Family.NUMBER, "decimal(18,2)", scale=2, whole_max=10**16 - 1)
DAY = ColumnType(Family.DATE, "date")
CLOCK = ColumnType(Family.TIMESTAMP, "datetime2(3)", scale=3)
INSTANT = ColumnType(Family.TIMESTAMP, "timestamp", scale=6, instant=True)
TEXT = ColumnType(Family.TEXT, "nvarchar(20)", length=20)
GUID = ColumnType(Family.GUID, "uniqueidentifier")

COLUMNS = [Column("id", NUMBER), Column("amount", NUMBER), Column("updated_at", CLOCK)]


class FakeDialect:
    name = "spark"
    encodings = ("utf-16le", "utf-8")
    encoding = "utf-16le"

    def using(self, encoding):
        other = copy.copy(self)
        other.encoding = encoding
        return other

    def before(self, column, value):
        return f"{column.name} < {value}"

    def since(self, column, value):
        return f"{column.name} >= {value}"

    def totals_query(self, relation, metrics, where=None):
        return f"SELECT count WHERE {where}"

    def repeats_query(self, relation, keys, where=None):
        return f"SELECT repeats of {', '.join(field.column.name for field in keys)} WHERE {where}"

    def most_repeated_query(self, relation, keys, shown, most, where=None):
        return "SELECT most repeated"

    def repeat_counts_query(self, relation, keys, key_hashes, where=None):
        return "SELECT repeat counts"


class FakeSide:
    def __init__(self, label, data, columns=COLUMNS, clock=datetime(2026, 12, 24, 18, 0, 30, 5, tzinfo=UTC)):
        self.label = label
        self.data = data
        self.dialect = FakeDialect()
        self.relation = Relation(table=("sales", "orders"))
        self.version = 7
        self.closed = False
        self.clock_reads = 0
        self.queries: list[str] = []
        self._columns = columns
        self._clock = clock

    def columns(self):
        if isinstance(self._columns, Exception):
            raise self._columns
        return list(self._columns)

    def now(self):
        self.clock_reads += 1
        if isinstance(self._clock, Exception):
            raise self._clock
        return self._clock

    def rows(self, sql):
        self.queries.append(sql)
        if sql.startswith("SELECT repeats"):
            found = self.data.get("repeats", (0, 0, 0))
            if isinstance(found, Exception):
                raise found
            return [found]
        if sql.startswith("SELECT most"):
            return self.data["most"]
        if sql.startswith("SELECT repeat counts"):
            return self.data["counts"]
        return [(self.data.get("changed", 0),)]

    def close(self):
        self.closed = True


class World:
    """Fake sides and fake reads. Each attempt takes the next entry of `attempts`."""

    def __init__(self):
        self.attempts = [({"rows": 10, "amount": 100}, {"rows": 10, "amount": 100})]
        self.sides: list[FakeSide] = []
        self.signed_in: list[str] = []
        self.found: dict[str, dict[str, Any]] = {}  # what signing in adds to a connection
        self.refusals: dict[str, list[Exception]] = {}
        self.totals_reads: list[tuple[list[str], str | None]] = []
        self.rows_calls: list[dict] = []
        self.columns: list[Column] | Exception = COLUMNS
        self.outcome: dict[str, Any] = {"different": 0, "in_flight": 0, "partial": False, "status": Status.PASS}

    def opener(self, side_spec):
        attempt, which = divmod(len(self.sides), 2)
        data = self.attempts[min(attempt, len(self.attempts) - 1)][which]
        side = FakeSide(f"erp: {'source' if which == 0 else 'target'}", data, self.columns)
        self.sides.append(side)
        return side

    def sign_in(self, connection, spark=None):
        self.signed_in.append(connection.name)
        if self.refusals.get(connection.name):
            raise self.refusals[connection.name].pop(0)
        return replace(connection, **self.found.get(connection.name, {}))

    def read_totals(self, source, target, pairs, window, spec=None):
        self.totals_reads.append(([pair.name for pair in pairs], window.label))
        metrics: list[tuple[str | None, str]] = [(None, "rows")]
        metrics += [(pair.name, kind) for pair in pairs for kind in ("sum", "min", "max", "nulls")]
        values = [
            {(name, kind): side.data["rows"] if name is None else side.data.get(name, 0) for name, kind in metrics}
            for side in (source, target)
        ]
        return checks.Totals(metrics, values[0], values[1], {}, "source sql", "target sql", 0.0)

    def check_rows(
        self, spec, source, target, pairs, keys, window, row_counts, *, show_values, show_keys, causes=None, near=None
    ):
        self.rows_calls.append({"pairs": [p.name for p in pairs], "keys": [k.name for k in keys], "counts": row_counts})
        result = CheckResult("rows", self.outcome["status"], "rows checked")
        mismatches = [Mismatch("missing_in_target", {"id": "1"})] if self.outcome["different"] else []
        return runner.rows.RowsOutcome(
            result, mismatches, self.outcome["different"], self.outcome["in_flight"], self.outcome["partial"]
        )


@pytest.fixture
def world(monkeypatch):
    fake = World()
    monkeypatch.setattr(runner.checks, "read_totals", fake.read_totals)
    monkeypatch.setattr(runner.rows, "check_rows", fake.check_rows)
    return fake


@pytest.fixture(autouse=True)
def waits(monkeypatch):
    slept: list[float] = []
    monkeypatch.setattr(runner, "_sleep", slept.append)
    return slept


def spec(*kinds, name="orders", **options):
    wanted = tuple(CheckSpec(kind) for kind in kinds or ("schema", "row_count", "totals"))
    side = SideSpec(Relation(table=("sales", "orders")), "erp")
    return TableSpec(name, side, SideSpec(Relation(table=("sales", "orders"))), checks=wanted, **options)


CUTOFF = CutoffSpec("updated_at", "updated_at", lag=timedelta(minutes=15))


def statuses(result):
    return {check.check: check.status for check in result.checks}


def test_matching_table_passes_in_order_of_cost(world, waits):
    result = runner.run_table(spec("rows", "totals", "row_count", "schema", keys=("id",)), world.opener)

    assert result.status is Status.PASS
    assert [check.check for check in result.checks] == ["schema", "row_count", "totals", "rows"]
    assert (result.source, result.target) == ("erp: source", "erp: target")
    assert (result.source_version, result.target_version) == (7, 7)
    assert world.rows_calls == [{"pairs": ["id", "amount", "updated_at"], "keys": ["id"], "counts": (10, 10)}]
    assert all(side.closed for side in world.sides)
    assert not result.rechecked and waits == []


def test_rows_alone_reads_only_the_row_count(world):
    runner.run_table(spec("rows"), world.opener)

    assert world.totals_reads == [([], None)]


def test_totals_read_covers_only_the_columns_the_check_names(world):
    table = replace(spec(), checks=(CheckSpec("totals", columns=("AMOUNT", "nope")),), recheck=False)

    result = runner.run_table(table, world.opener)

    assert world.totals_reads == [(["amount"], None)]
    assert result.status is Status.ERROR and "nope" in result.checks[0].message


def test_a_failure_is_checked_again_with_the_same_cutoff(world, waits):
    world.attempts = [({"rows": 10}, {"rows": 9}), ({"rows": 10}, {"rows": 10})]

    result = runner.run_table(spec(cutoff=CUTOFF), world.opener)

    assert result.status is Status.PASS and result.rechecked
    assert waits == [10.0]
    assert len(world.sides) == 4 and all(side.closed for side in world.sides)
    assert [label for _, label in world.totals_reads] == ["updated_at before 2026-12-24 17:45:30"] * 2


def test_the_cutoff_is_not_worked_out_again(world, monkeypatch):
    world.attempts = [({"rows": 10}, {"rows": 9})]
    calls = []
    original = runner.resolve_cutoff

    def counting(*args):
        calls.append(args)
        return original(*args)

    monkeypatch.setattr(runner, "resolve_cutoff", counting)

    runner.run_table(spec(cutoff=CUTOFF), world.opener)

    assert len(calls) == 1


def test_no_recheck_when_switched_off(world, waits):
    world.attempts = [({"rows": 10}, {"rows": 9})]

    result = runner.run_table(spec(recheck=False), world.opener)

    assert result.status is Status.FAIL and not result.rechecked and waits == []


def test_no_recheck_when_only_the_schema_failed(world, waits):
    result = runner.run_table(spec("schema", rename={"amount": "nothing"}), world.opener)

    assert statuses(result) == {"schema": Status.FAIL}
    assert waits == []


def test_changed_rows_are_counted_only_when_something_differs(world):
    runner.run_table(spec(cutoff=CUTOFF), world.opener)
    assert world.sides[0].queries == []

    world.sides.clear()
    world.attempts = [({"rows": 10, "changed": 3}, {"rows": 12})]
    result = runner.run_table(spec(cutoff=CUTOFF, recheck=False), world.opener)

    assert world.sides[0].queries == ["SELECT count WHERE updated_at >= 2026-12-24 17:45:30"]
    assert statuses(result)["row_count"] is Status.WARN


def test_rows_that_changed_after_the_cutoff_explain_the_totals(world):
    world.attempts = [({"rows": 9, "amount": 90}, {"rows": 10, "amount": 100})]
    world.outcome["in_flight"] = 1

    result = runner.run_table(spec("row_count", "totals", "rows", keys=("id",), cutoff=CUTOFF), world.opener)

    assert result.status is Status.PASS and not result.rechecked
    assert result.checks[0].message == "explained by 1 row that changed after the cut-off"
    assert result.checks[1].status is Status.PASS
    assert all(measure.status is Status.PASS for check in result.checks for measure in check.measures)


@pytest.mark.parametrize("change", [{"different": 1}, {"partial": True}, {"in_flight": 0}])
def test_totals_stay_failed_without_proof(world, change):
    world.attempts = [({"rows": 9}, {"rows": 10})]
    world.outcome.update({"in_flight": 1} | change)

    result = runner.run_table(spec("row_count", "rows", recheck=False), world.opener)

    assert statuses(result)["row_count"] is Status.FAIL


def test_totals_of_a_column_that_rows_did_not_compare_are_not_explained(world):
    world.attempts = [({"rows": 10, "amount": 90}, {"rows": 10, "amount": 100})]
    world.outcome["in_flight"] = 2
    checks_wanted = (CheckSpec("row_count"), CheckSpec("totals"), CheckSpec("rows", columns=("updated_at",)))
    table = replace(spec(keys=("id",), recheck=False), checks=checks_wanted)

    result = runner.run_table(table, world.opener)

    assert statuses(result)["totals"] is Status.FAIL


@pytest.mark.parametrize(
    ("error", "message"),
    [
        (ConnectionFailed("Can't reach erp.\nCheck the server name."), "Can't reach erp.\nCheck the server name."),
        (ValueError("first line\nsecond line"), "ValueError: first line second line"),
        (KeyError(), "KeyError"),
    ],
)
def test_an_exception_becomes_an_error_result(world, waits, error, message):
    world.columns = error

    result = runner.run_table(spec(), world.opener)

    assert result.status is Status.ERROR
    assert [(check.check, check.message) for check in result.checks] == [("setup", message)]
    assert result.rechecked and waits == [10.0]
    assert all(side.closed for side in world.sides)


def test_an_exception_keeps_the_checks_already_done(world, monkeypatch):
    def broken(*args, **kwargs):
        raise RuntimeError("lost the connection")

    monkeypatch.setattr(runner.rows, "check_rows", broken)

    result = runner.run_table(spec("schema", "row_count", "rows", recheck=False), world.opener)

    assert statuses(result) == {"schema": Status.PASS, "row_count": Status.PASS, "rows": Status.ERROR}


def test_the_first_side_is_closed_when_the_second_cannot_open(world):
    def opener(side_spec):
        if world.sides:
            raise ConnectionFailed("No target.")
        return world.opener(side_spec)

    result = runner.run_table(spec(recheck=False), opener)

    assert result.status is Status.ERROR and world.sides[0].closed
    assert (result.source, result.target) == ("erp: sales.orders", "sales.orders")


@pytest.mark.parametrize(
    ("options", "message"),
    [
        ({"keys": ("nope",)}, "keys names nope, but it isn't a column on both sides"),
        ({"cutoff": CutoffSpec("nope", "updated_at", lag=timedelta(0))}, "cut-off column nope isn't in the source"),
        ({"cutoff": CutoffSpec("updated_at", "nope", lag=timedelta(0))}, "cut-off column nope isn't in the target"),
    ],
)
def test_wrong_column_names_are_explained(world, options, message):
    result = runner.run_table(spec("row_count", "rows", recheck=False, **options), world.opener)

    assert result.status is Status.ERROR and message in result.checks[-1].message


# Duplicates


def repeats(world, source, target, *, wanted=("row_count", "duplicates"), **options):
    world.attempts = [({"rows": 10} | source, {"rows": 10} | target)]
    options = {"recheck": False, "keys": ("id",)} | options
    result = runner.run_table(spec(*wanted, **options), world.opener)
    return result, next(check for check in result.checks if check.check == "duplicates")


@pytest.mark.parametrize(
    ("source", "target", "status", "message"),
    [
        ((0, None, None), (0, None, None), Status.PASS, "No repeated rows, by id"),
        ((1, 2, 5), (1, 2, 5), Status.PASS, "Source and target have the same 1 repeated row, by id"),
        ((0, None, None), (2, 5, 9), Status.FAIL, "Target has 3 more repeated rows than source (3 against 0), by id"),
        ((2, 5, 9), (2, 4, 9), Status.WARN, "Target has 1 fewer repeated row than source (2 against 3), by id"),
        ((1, 2, 5), (1, 2, 6), Status.FAIL, "Both sides have 1 repeated row, by id, but not the same ones"),
    ],
)
def test_repeated_keys(world, source, target, status, message):
    more = {"most": [], "counts": []}
    result, check = repeats(world, {"repeats": source} | more, {"repeats": target} | more)

    assert (check.status, check.message) == (status, message)
    assert result.status is status
    assert world.sides[0].queries[0] == "SELECT repeats of id WHERE None"


def test_repeated_keys_are_listed_when_the_rows_check_does_not(world):
    most = [("AB" * 32, 3, "7.00"), ("cd" * 32, 2, "8.00")]
    source = {"repeats": (1, 2, 5), "counts": [("cd" * 32, 2)]}
    target = {"repeats": (2, 5, 9), "most": most}

    result, _ = repeats(world, source, target)
    hidden, _ = repeats_again(world, source, target, show_keys=False)
    listed, _ = repeats_again(world, source, target, wanted=("duplicates", "rows"))

    assert result.mismatches == [
        Mismatch("duplicate_in_target", {"id": "7.00"}, reason="3 rows in target, 0 in source")
    ]
    assert hidden.mismatches[0].keys == {"key_hash": "ab" * 8}
    assert listed.mismatches == []


def repeats_again(world, *args, **options):
    world.sides.clear()
    return repeats(world, *args, **options)


def test_without_keys_the_whole_row_must_repeat(world):
    _, check = repeats(world, {}, {}, keys=())

    assert check.message == "No repeated rows, by the whole row"
    assert world.sides[0].queries[0] == "SELECT repeats of id, amount, updated_at WHERE None"


def test_duplicates_in_chosen_columns(world):
    world.attempts = [({"rows": 10}, {"rows": 10})]
    chosen = CheckSpec("duplicates", columns=("AMOUNT",))
    wrong = CheckSpec("duplicates", columns=("nope",))

    result = runner.run_table(replace(spec(keys=("id",)), checks=(chosen,)), world.opener)
    refused = runner.run_table(replace(spec(recheck=False), checks=(wrong,)), world.opener)

    assert result.checks[0].message == "No repeated rows, by amount"
    assert refused.status is Status.ERROR and "nope" in refused.checks[0].message


def test_empty_tables_have_no_verdict_on_duplicates(world):
    _, check = repeats(world, {"rows": 0}, {"rows": 0})

    assert (check.status, check.message) == (Status.WARN, checks.BOTH_EMPTY)


def test_a_failed_search_for_duplicates_leaves_the_other_checks(world):
    result, check = repeats(world, {"repeats": RuntimeError("out of memory")}, {})

    assert statuses(result) == {"row_count": Status.PASS, "duplicates": Status.ERROR}
    assert "out of memory" in check.message


def test_old_versions_of_changed_rows_are_no_duplicates(world):
    source = {"rows": 9, "changed": 1, "most": [], "counts": []}
    target = {"repeats": (1, 2, 5), "most": [], "counts": []}

    _, check = repeats(world, source, target, cutoff=CUTOFF)
    world.sides.clear()
    world.outcome["in_flight"] = 1
    explained, _ = repeats(world, source, target, cutoff=CUTOFF, wanted=("row_count", "duplicates", "rows"))

    assert check.status is Status.WARN and "changed since" in check.message
    assert explained.status is Status.PASS


# Choosing metrics


def test_only_the_chosen_metrics_run(project, world):
    result = project(spec(), metrics=["duplicates", "row_count"], results=False, spark="spark")

    assert [check.check for check in result.tables[0].checks] == ["row_count", "duplicates"]
    assert result.tables[0].metrics == ("row_count", "duplicates")
    assert "Metrics validated: row_count, duplicates. Not validated: schema, nulls" in report.to_text(result)


def test_full_runs_everything(project, world):
    result = project(spec("rows"), metrics="full", results=False, spark="spark")

    assert [check.check for check in result.tables[0].checks] == ["schema", "row_count", "duplicates", "totals", "rows"]
    assert "Metrics validated" not in report.to_text(result)


def test_a_table_without_such_a_column_passes_on_its_other_checks(world):
    both = (CheckSpec("row_count"), CheckSpec("totals", metrics=("text_length",)))
    alone = both[1:]

    passed = runner.run_table(replace(spec(), checks=both), world.opener)
    warned = runner.run_table(replace(spec(), checks=alone), world.opener)

    assert passed.status is Status.PASS and warned.status is Status.WARN
    assert warned.checks[0].message == checks.NO_SUCH_COLUMN


# Cut-off rules


def _zone(name):
    try:
        return ZoneInfo(name)
    except ZoneInfoNotFoundError:
        pytest.skip(f"no time zone data for {name}")


def utc(*parts):
    return datetime(*parts, tzinfo=UTC)  # type: ignore[misc]


def clock(*parts):
    return datetime(*parts)


IST = timezone(timedelta(hours=5, minutes=30))
NOW = utc(2026, 12, 24, 18, 0, 0, 999)
NOW_IST = datetime(2026, 12, 25, 1, 0, 0, tzinfo=IST)
LAG: dict[str, Any] = {"lag": timedelta(minutes=15)}


@pytest.mark.parametrize(
    ("source", "target", "cut", "now", "zone", "expected"),
    [
        pytest.param(CLOCK, CLOCK, LAG, NOW, "UTC", (clock(2026, 12, 24, 17, 45),) * 2, id="clock-clock"),
        pytest.param(
            CLOCK, INSTANT, LAG, NOW, "UTC", (clock(2026, 12, 24, 17, 45), utc(2026, 12, 24, 17, 45)),
            id="clock-instant-utc",
        ),
        pytest.param(
            CLOCK, INSTANT, LAG, NOW, "Asia/Kolkata", (clock(2026, 12, 24, 23, 15), utc(2026, 12, 24, 17, 45)),
            id="clock-instant-kolkata",
        ),
        pytest.param(
            CLOCK, INSTANT, LAG, NOW, "America/New_York", (clock(2026, 12, 24, 12, 45), utc(2026, 12, 24, 17, 45)),
            id="server-in-utc-values-in-new-york",
        ),
        pytest.param(
            CLOCK, CLOCK, {"lag": timedelta(hours=2)}, utc(2026, 3, 8, 8), "America/New_York",
            (clock(2026, 3, 8, 1),) * 2,
            id="lag-across-a-clock-change",
        ),
        pytest.param(
            CLOCK, INSTANT, {"at": clock(2026, 12, 1, 6)}, NOW, "Asia/Kolkata",
            (clock(2026, 12, 1, 6), utc(2026, 12, 1, 0, 30)),
            id="at-without-offset-server-in-utc",
        ),
        pytest.param(CLOCK, TEXT, LAG, NOW_IST, "UTC", (clock(2026, 12, 25, 0, 45),) * 2, id="clock-text"),
        pytest.param(TEXT, CLOCK, LAG, NOW_IST, "UTC", (clock(2026, 12, 25, 0, 45),) * 2, id="text-clock"),
        pytest.param(INSTANT, TEXT, LAG, NOW_IST, "UTC", (utc(2026, 12, 24, 19, 15),) * 2, id="instant-text"),
        pytest.param(DAY, TEXT, LAG, NOW, "UTC", (date(2026, 12, 24), clock(2026, 12, 24)), id="date-text"),
        pytest.param(INSTANT, INSTANT, LAG, NOW_IST, "UTC", (utc(2026, 12, 24, 19, 15),) * 2, id="instant-instant"),
        pytest.param(
            INSTANT, CLOCK, LAG, NOW, "UTC", (utc(2026, 12, 24, 17, 45), clock(2026, 12, 24, 17, 45)),
            id="instant-clock",
        ),
        pytest.param(
            INSTANT, CLOCK, LAG, NOW, "Asia/Kolkata", (utc(2026, 12, 24, 17, 45), clock(2026, 12, 24, 23, 15)),
            id="instant-clock-kolkata",
        ),
        pytest.param(DAY, DAY, LAG, NOW_IST, "UTC", (date(2026, 12, 25),) * 2, id="date-date-uses-server-day"),
        pytest.param(
            DAY, CLOCK, LAG, NOW, "UTC", (date(2026, 12, 24), clock(2026, 12, 24)), id="date-clock",
        ),
        pytest.param(
            CLOCK, DAY, LAG, NOW, "UTC", (clock(2026, 12, 24), date(2026, 12, 24)), id="clock-date",
        ),
        pytest.param(
            DAY, INSTANT, LAG, NOW, "Asia/Kolkata", (date(2026, 12, 24), utc(2026, 12, 23, 18, 30)),
            id="date-instant",
        ),
        pytest.param(
            CLOCK, INSTANT, LAG, NOW_IST, "Asia/Kolkata", (clock(2026, 12, 25, 0, 45), utc(2026, 12, 24, 19, 15)),
            id="server-at-0530",
        ),
        pytest.param(
            INSTANT, CLOCK, LAG, NOW_IST, "UTC", (utc(2026, 12, 24, 19, 15), clock(2026, 12, 24, 19, 15)),
            id="server-at-0530-instant-clock-utc",
        ),
        pytest.param(
            INSTANT, CLOCK, LAG, NOW_IST, "Asia/Kolkata", (utc(2026, 12, 24, 19, 15), clock(2026, 12, 25, 0, 45)),
            id="server-at-0530-instant-clock-kolkata",
        ),
        pytest.param(
            CLOCK, INSTANT, {"at": clock(2026, 12, 1, 6)}, NOW_IST, "Asia/Kolkata",
            (clock(2026, 12, 1, 6), utc(2026, 12, 1, 0, 30)),
            id="at-without-offset",
        ),
        pytest.param(
            INSTANT, INSTANT, {"at": clock(2026, 12, 1, 6)}, NOW_IST, "UTC", (utc(2026, 12, 1, 0, 30),) * 2,
            id="at-without-offset-instant-source",
        ),
        pytest.param(
            CLOCK, INSTANT, {"at": datetime(2026, 12, 1, 6, tzinfo=IST)}, NOW, "UTC",
            (clock(2026, 12, 1, 0, 30), utc(2026, 12, 1, 0, 30)),
            id="at-with-offset",
        ),
        pytest.param(
            CLOCK, CLOCK, {"at": datetime(2026, 12, 1, 0, 0, tzinfo=UTC)}, NOW, "Asia/Kolkata",
            (clock(2026, 12, 1, 5, 30),) * 2,
            id="at-with-offset-converted-to-time-zone",
        ),
        pytest.param(CLOCK, CLOCK, {"at": date(2026, 12, 1)}, NOW, "UTC", (clock(2026, 12, 1),) * 2, id="at-date"),
        pytest.param(NUMBER, NUMBER, {"at": Decimal("5000")}, NOW, "UTC", (Decimal("5000"),) * 2, id="number"),
    ],
)  # fmt: skip
def test_resolve_cutoff(source, target, cut, now, zone, expected):
    if zone != "UTC":
        _zone(zone)
    cutoff = CutoffSpec("c", "c", **cut)

    resolved = runner.resolve_cutoff(cutoff, Column("c", source), Column("c", target), now, zone)

    assert resolved == expected
    assert [type(value) for value in resolved] == [type(value) for value in expected]
    assert [getattr(v, "tzinfo", None) is None for v in resolved] == [
        getattr(v, "tzinfo", None) is None for v in expected
    ]


@pytest.mark.parametrize(
    ("source", "target", "cut", "message"),
    [
        (NUMBER, NUMBER, LAG, "is a number, so a lag can't be used"),
        (NUMBER, NUMBER, {"at": date(2026, 1, 1)}, "is a number, so a date can't be used"),
        (GUID, CLOCK, LAG, "is uniqueidentifier. Use a date"),
        (NUMBER, CLOCK, LAG, "number on one side"),
        (NUMBER, TEXT, {"at": Decimal(5)}, "number on one side"),
        (CLOCK, CLOCK, {"at": Decimal(5)}, "must be a date or date-time"),
    ],
)
def test_resolve_cutoff_errors(source, target, cut, message):
    with pytest.raises(ConfigError, match=message):
        runner.resolve_cutoff(CutoffSpec("c", "c", **cut), Column("c", source), Column("c", target), NOW, "UTC")


def test_an_unknown_time_zone_is_a_config_error():
    with pytest.raises(ConfigError, match="tzdata"):
        runner.resolve_cutoff(
            CutoffSpec("c", "c", **LAG), Column("c", CLOCK), Column("c", INSTANT), NOW, "Mars/Olympus"
        )


# Whole runs


CONNECTIONS = {name: ConnectionSpec(name) for name in ("erp", "other", "warehouse", "unused")}


@pytest.fixture
def project(world, monkeypatch):
    """`run` over tables given directly, with no files, platform or connections."""
    settings = Settings(connections=CONNECTIONS, save_results=False)
    tables: list[TableSpec] = []
    monkeypatch.setattr(runner.config, "load_checks", lambda *args: tables)
    monkeypatch.setattr(runner.platforms, "get_spark", lambda spark=None: spark)
    monkeypatch.setattr(runner, "open_side", lambda side, loaded, spark: world.opener(side))
    monkeypatch.setattr(runner, "sign_in", world.sign_in)

    def go(*specs, **options):
        tables[:] = specs
        options.setdefault("max_parallel", 1)
        return runner.run("checks", options.pop("settings", settings), **options)

    return go


def test_run_reports_every_table(project, capsys):
    result = project(spec(name="first"), spec(name="second"))

    assert result.passed and [table.name for table in result.tables] == ["first", "second"]
    assert result.package_version and result.run_id and result.saved_to is None
    printed = capsys.readouterr().out
    assert "PASS   first" in printed and "2 tables, 0 failed" in printed


def test_run_is_quiet_when_not_verbose(project, capsys):
    project(spec(), verbose=False)

    assert capsys.readouterr().out == ""


def test_run_in_parallel_keeps_the_order(monkeypatch, project):
    names = [f"t{number}" for number in range(12)]
    monkeypatch.setattr(runner, "open_side", lambda side, loaded, spark: FakeSide("s", {"rows": 1}))

    result = project(*[spec(name=name) for name in names], max_parallel=4, verbose=False)

    assert [table.name for table in result.tables] == names and result.passed


def failing(world):
    world.attempts = [({"rows": 10}, {"rows": 9})]


def test_run_raises_after_the_summary(project, world, capsys):
    failing(world)

    with pytest.raises(CheckFailed, match="1 of 1 tables didn't pass: orders") as caught:
        project(spec(recheck=False))

    assert caught.value.result is not None and caught.value.result.status is Status.FAIL
    assert "1 failed" in capsys.readouterr().out


@pytest.mark.parametrize(
    ("stop_on_fail", "raise_on_fail", "raises"),
    [(False, None, False), (False, True, True), (True, False, False), (True, None, True)],
)
def test_stopping(project, world, stop_on_fail, raise_on_fail, raises):
    failing(world)
    table = spec(recheck=False, stop_on_fail=stop_on_fail)

    if raises:
        with pytest.raises(CheckFailed):
            project(table, raise_on_fail=raise_on_fail, verbose=False)
    else:
        assert not project(table, raise_on_fail=raise_on_fail, verbose=False).passed


class Saver:
    def __init__(self, monkeypatch, error=None):
        self.calls: list[tuple] = []
        self.error = error
        monkeypatch.setattr(runner.store, "save", self)

    def __call__(self, run, spark, schema, prefix):
        self.calls.append((spark, schema, prefix))
        if self.error:
            raise self.error
        return "dq.dqparity_*"


SAVING = Settings(connections={}, results_schema="dq", save_results=True)


@pytest.mark.parametrize(
    ("settings", "results", "schema"),
    [(SAVING, None, "dq"), (SAVING, False, None), (Settings({}), True, None), (Settings({}), "audit", "audit")],
)
def test_where_results_are_saved(project, monkeypatch, settings, results, schema):
    saver = Saver(monkeypatch)

    result = project(spec(), settings=settings, results=results, spark="spark", verbose=False)

    if results is False:
        assert saver.calls == [] and result.saved_to is None
    else:
        assert saver.calls == [("spark", schema, "dqparity_")] and result.saved_to == "dq.dqparity_*"


def test_a_save_failure_is_reported_and_raised(project, monkeypatch, capsys):
    Saver(monkeypatch, RuntimeError("no permission"))

    with pytest.raises(DQParityError, match=r"weren't saved. RuntimeError: no permission") as caught:
        project(spec(), settings=SAVING, spark="spark")

    assert vars(caught.value)["result"].passed
    printed = capsys.readouterr().out
    assert "1 table, 0 failed" in printed and "WARNING: the results weren't saved" in printed


def test_a_save_failure_does_not_hide_failed_tables(project, world, monkeypatch, capsys):
    failing(world)
    Saver(monkeypatch, RuntimeError("no permission"))

    with pytest.raises(CheckFailed) as caught:
        project(spec(recheck=False), settings=SAVING, spark="spark")

    assert caught.value.__suppress_context__
    assert "WARNING: the results weren't saved" in capsys.readouterr().out


def test_saving_needs_spark(project):
    with pytest.raises(DQParityError, match="needs a Spark session"):
        project(spec(), settings=SAVING, verbose=False)


# Values quoted by an engine

SECRET = "Jane O'Brien"
QUOTING = f"Conversion failed when converting the nvarchar value '{SECRET}' to data type int."


@pytest.mark.parametrize("stage", ["setup", "row_count", "rows", "save"])
def test_a_value_quoted_by_the_engine_never_gets_out(project, world, monkeypatch, capsys, caplog, stage):
    def quote_a_value(*args, **kwargs):
        raise RuntimeError(QUOTING)

    if stage == "setup":
        world.columns = RuntimeError(QUOTING)
    elif stage == "row_count":
        monkeypatch.setattr(runner.checks, "read_totals", quote_a_value)
    elif stage == "rows":
        monkeypatch.setattr(runner.rows, "check_rows", quote_a_value)
    else:
        Saver(monkeypatch, RuntimeError(QUOTING))

    with pytest.raises(DQParityError) as caught:
        project(spec("row_count", "rows"), settings=SAVING if stage == "save" else Settings({}), spark="spark")

    run = vars(caught.value).get("result")
    assert run is not None
    loud = [record for record in caplog.records if record.levelno >= logging.WARNING]
    shown = [
        capsys.readouterr().out,
        "".join(traceback.format_exception(caught.value)),
        report.to_text(run),
        report.to_html(run),
        *(check.message for table in run.tables for check in table.checks),
        *(record.getMessage() + str(record.exc_info or "") for record in loud),
    ]
    assert not [text for text in shown if "Jane" in text or "Brien" in text]
    assert any("Conversion failed" in text for text in shown)


# Signing in before the tables


def on(connection, name, target=None):
    """A table read from `connection`, and written to `target` or the Spark session."""
    side = Relation(table=("sales", name))
    loaded = side if target != connection else Relation(table=("copy_of_sales", name))
    return replace(spec(name=name), source=SideSpec(side, connection), target=SideSpec(loaded, target))


def check_messages(table):
    return [(check.check, check.status, check.message) for check in table.checks]


def test_a_refused_login_is_sent_once(project, world, waits):
    world.refusals["erp"] = [LoginFailed("erp: Login failed.")] * 10
    tables = [on("erp", f"t{number}") for number in range(6)]

    result = project(*tables, on("other", "fine"), max_parallel=4, raise_on_fail=False, verbose=False)

    assert sorted(world.signed_in) == ["erp", "other"]
    assert waits == []
    assert len(world.sides) == 2  # only the table on the working connection
    for table in result.tables[:6]:
        assert check_messages(table) == [("setup", Status.ERROR, "erp: Login failed.")]
        assert not table.rechecked and table.source.startswith("erp: ")
    assert result.tables[6].status is Status.PASS


def test_an_unreachable_server_is_tried_twice_for_the_whole_run(project, world, waits):
    world.refusals["erp"] = [ConnectionFailed("erp: Couldn't reach the server.")] * 2

    result = project(on("erp", "a"), on("erp", "b"), raise_on_fail=False, verbose=False)

    assert world.signed_in == ["erp", "erp"] and waits == [10.0] and world.sides == []
    assert [table.checks[0].message for table in result.tables] == ["erp: Couldn't reach the server."] * 2


def test_tables_are_checked_when_the_second_sign_in_works(project, world, waits):
    world.refusals["erp"] = [RuntimeError("the network blinked")]

    result = project(on("erp", "a"), verbose=False)

    assert result.passed and world.signed_in == ["erp", "erp"] and waits == [10.0]


def test_an_unexpected_sign_in_error_reads_like_any_other(project, world):
    world.refusals["erp"] = [RuntimeError("no route")] * 2

    result = project(on("erp", "a"), raise_on_fail=False, verbose=False)

    assert check_messages(result.tables[0]) == [("setup", Status.ERROR, "RuntimeError: no route")]


def test_a_broken_target_connection(project, world):
    world.refusals["warehouse"] = [LoginFailed("warehouse: Login failed.")]

    result = project(on("erp", "a", "warehouse"), on("erp", "b"), raise_on_fail=False, verbose=False)

    assert check_messages(result.tables[0]) == [("setup", Status.ERROR, "warehouse: Login failed.")]
    assert result.tables[1].status is Status.PASS
    assert sorted(world.signed_in) == ["erp", "warehouse"]


def test_only_the_connections_in_use_are_tried(project, world):
    project(on("erp", "a"), on("erp", "b", "erp"), verbose=False)

    assert world.signed_in == ["erp"]


def test_a_config_error_is_not_tried_again(project, world, waits):
    world.refusals["erp"] = [ConfigError("The environment variable PW isn't set.")] * 2

    result = project(on("erp", "a"), raise_on_fail=False, verbose=False)

    assert world.signed_in == ["erp"] and waits == []
    assert result.tables[0].checks[0].message == "The environment variable PW isn't set."


# What signing in finds out, and what is read at the same time


def test_the_signed_in_connections_are_used_and_their_notes_printed(project, world, monkeypatch, capsys):
    note = "read through a pipeline, because the Fabric connection uses a gateway"
    world.found["erp"] = {"driver": "pipeline", "note": note}
    opened = []
    monkeypatch.setattr(
        runner, "open_side", lambda side, loaded, spark: opened.append(loaded.connections) or world.opener(side)
    )

    project(on("erp", "a"))

    assert f"erp: {note}." in capsys.readouterr().out
    assert opened[0]["erp"].driver == "pipeline" and opened[0]["other"] == CONNECTIONS["other"]
    assert CONNECTIONS["erp"].note is None


def test_notes_are_not_printed_when_quiet(project, world, capsys):
    world.found["erp"] = {"driver": "pipeline", "note": "read through a pipeline, because of a test"}

    project(on("erp", "a"), verbose=False)

    assert capsys.readouterr().out == ""


@pytest.mark.parametrize(
    ("found", "asked", "workers"),
    [
        ({}, None, 4),
        ({"erp": {"driver": "pipeline"}}, None, 10),
        ({"erp": {"driver": "copy"}}, None, 10),
        ({"erp": {"driver": "pipeline"}}, 2, 2),
        ({"unused": {"driver": "pipeline"}}, None, 4),
    ],
)
def test_how_many_tables_are_checked_at_once(project, world, monkeypatch, found, asked, workers):
    world.found.update(found)
    used = []
    monkeypatch.setattr(runner, "_run_all", lambda specs, opener, broken, limit, verbose: used.append(limit) or [])
    monkeypatch.setattr(runner, "_link", lambda specs, tables: None)

    project(on("erp", "a"), max_parallel=asked, verbose=False)

    assert used == [workers]


class Encoded(FakeDialect):
    def __init__(self, name, encodings):
        self.name, self.encodings, self.encoding = name, encodings, encodings[0]


@pytest.mark.parametrize(
    ("source", "expected"), [(("mysql", ("utf-16le", "utf-8")), "utf-8"), (("tsql", ("utf-16le",)), "utf-16le")]
)
def test_both_sides_hash_in_the_shared_encoding(world, source, expected):
    used = []

    class Recording(FakeSide):
        def columns(self):
            used.append(self.dialect.encoding)
            return super().columns()

    sides = [Recording("s", {"rows": 1}), Recording("t", {"rows": 1})]
    sides[0].dialect = Encoded(*source)
    waiting = iter(sides)

    runner.run_table(spec("row_count"), lambda side: next(waiting))

    assert used == [expected, expected]


@pytest.mark.parametrize(("cutoff", "reads"), [(CUTOFF, 1), (None, 0)])
def test_the_clock_is_read_only_for_a_cutoff(world, cutoff, reads):
    runner.run_table(spec("row_count", cutoff=cutoff), world.opener)

    assert [side.clock_reads for side in world.sides] == [reads, 0]


def test_columns_and_clock_are_read_at_the_same_time():
    together = threading.Barrier(3, timeout=10)

    class Waiting(FakeSide):
        def columns(self):
            together.wait()
            return super().columns()

        def now(self):
            together.wait()
            return super().now()

    sides = iter([Waiting("s", {"rows": 1}), Waiting("t", {"rows": 1})])

    result = runner.run_table(spec("schema", cutoff=CUTOFF, recheck=False), lambda side: next(sides))

    assert result.status is Status.PASS


@pytest.mark.parametrize(
    ("source", "clock", "target", "message"),
    [
        ("no columns", "no clock", "no target", "no columns"),
        (None, "no clock", "no target", "no clock"),
        (None, None, "no target", "no target"),
    ],
)
def test_the_sources_error_is_reported_first(source, clock, target, message):
    first = FakeSide("s", {}, RuntimeError(source) if source else COLUMNS)
    if clock:
        first._clock = RuntimeError(clock)
    sides = iter([first, FakeSide("t", {}, RuntimeError(target))])

    result = runner.run_table(spec("schema", cutoff=CUTOFF, recheck=False), lambda side: next(sides))

    assert [check.message for check in result.checks] == [f"RuntimeError: {message}"]


def _map_file(tmp_path, extra=""):
    path = tmp_path / "map.yml"
    path.write_text(
        "settings: {connections: {erp: {server: s, database: d}}}\n"
        "tables:\n  - {name: orders, source: {connection: erp, table: sales.orders, filter: id > 0},\n"
        "     target: {table: silver.orders}, keys: [id]}\n"
        "not_checked:\n  - {source: audit_log, reason: no Fabric table}\n  - {target: silver.calendar}\n" + extra,
        encoding="utf-8",
    )
    return path


@pytest.fixture
def mapped(world, monkeypatch):
    monkeypatch.setattr(runner.platforms, "get_spark", lambda spark=None: spark)
    monkeypatch.setattr(runner, "open_side", lambda side, loaded, spark: world.opener(side))
    monkeypatch.setattr(runner, "sign_in", world.sign_in)


def test_run_takes_a_map_file_and_writes_the_report(mapped, tmp_path, capsys):
    result = runner.run(str(_map_file(tmp_path)), report=tmp_path / "out" / "run.html")

    assert result.status is Status.WARN and result.passed
    assert [item.table for item in result.not_checked] == ["audit_log", "silver.calendar"]
    assert result.tables[0].source_filter == "id > 0"
    assert result.to_dict()["not_checked"][0] == {
        "table": "audit_log",
        "side": "source",
        "reason": "no Fabric table when the map was saved",
        "expected": False,
    }
    printed = capsys.readouterr().out
    assert "1 not checked" in printed and "audit_log: no Fabric table when the map was saved" in printed
    assert "silver.calendar (Fabric)" in result._repr_html_()
    assert "audit_log" in (tmp_path / "out" / "run.html").read_text(encoding="utf-8")


def test_a_map_of_left_out_tables_passes(mapped, tmp_path):
    path = _map_file(tmp_path)
    path.write_text(path.read_text(encoding="utf-8").replace("no Fabric table", "left out"), encoding="utf-8")

    assert runner.run(str(path), verbose=False).status is Status.PASS


def test_the_report_path_is_checked_before_any_query(mapped, world, tmp_path):
    with pytest.raises(ConfigError, match=r"\.html"):
        runner.run(str(_map_file(tmp_path)), report=tmp_path / "run.pdf")
    assert world.signed_in == [] and world.sides == []


def test_a_report_that_cannot_be_written(mapped, tmp_path, capsys):
    (tmp_path / "run.html").mkdir()

    with pytest.raises(DQParityError, match="the report wasn't written") as raised:
        runner.run(str(_map_file(tmp_path)), report=tmp_path / "run.html")
    assert raised.value.result.tables


def test_a_failed_table_wins_over_an_unwritten_report(mapped, world, tmp_path):
    (tmp_path / "run.html").mkdir()
    world.attempts = [({"rows": 10}, {"rows": 9})]

    with pytest.raises(CheckFailed):
        runner.run(str(_map_file(tmp_path)), report=tmp_path / "run.html", verbose=False)


def test_a_table_is_not_compared_with_itself(project, world):
    same = Relation(table=("sales", "orders"))
    itself = replace(
        spec(name="orders"), source=SideSpec(same, None), target=SideSpec(Relation(table=("Sales", "ORDERS")))
    )
    with pytest.raises(ConfigError, match="orders is compared with itself"):
        project(itself, verbose=False)
    assert world.signed_in == []
