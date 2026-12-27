import threading
from dataclasses import replace
from datetime import date, datetime, timedelta
from decimal import Decimal

import pytest
from fakes import FakeSide, pair

from dqparity import checks
from dqparity.checks import check_row_count, check_schema, check_totals, read_totals
from dqparity.model import CheckSpec, Column, ColumnType, Family, How, Pair, Pairing, Status, Tolerance, Window

ID = pair("id", Family.NUMBER)
AMOUNT = pair("amount", Family.NUMBER, scale=2)
NAME = pair("name", Family.TEXT)
AT = pair("at", Family.TIMESTAMP)
PAIRS = [ID, AMOUNT, NAME, AT]


def table(count=10):
    return [
        {"id": i, "amount": Decimal(i) + Decimal("0.25"), "name": f"Zo\u00eb number {i}",
         "at": datetime(2024, 1, 1) + timedelta(hours=i)}
        for i in range(1, count + 1)
    ]  # fmt: skip


def run(source, target, pairs=PAIRS, *, changed_since=None, window=None, show_values=True, **spec):
    totals = read_totals(FakeSide(source), FakeSide(target), pairs, window or Window())
    return (
        check_row_count(CheckSpec("row_count", **spec), totals, changed_since),
        check_totals(CheckSpec("totals", **spec), totals, pairs, changed_since, show_values=show_values),
    )


def failures(result):
    return {(m.column, m.metric) for m in result.measures if m.status is not Status.PASS}


def test_identical_tables_pass():
    rows, totals = run(table(), table())
    assert rows.status is Status.PASS
    assert rows.message == "Source and target both have 10 rows"
    assert totals.status is Status.PASS
    assert totals.message == "Totals match in 4 columns"
    assert totals.source_sql and totals.target_sql
    assert len(totals.measures) == 4 + 4 + 2 + 3


def test_missing_row():
    rows, totals = run(table(200), table(200)[:-1])
    assert rows.status is Status.FAIL
    assert rows.message == "Target has 1 fewer row than source (199 of 200)"
    assert rows.measures[0].difference == "-1"
    assert totals.status is Status.FAIL


def test_duplicate_row():
    rows, totals = run(table(), [*table(), table()[3]])
    assert rows.status is Status.FAIL
    assert rows.message == "Target has 1 more row than source (11 against 10)"
    assert totals.status is Status.FAIL


def test_thousands_separators():
    totals = read_totals(FakeSide(table(2000)), FakeSide(table(1988)), [], Window())
    result = check_row_count(CheckSpec("row_count"), totals, None)
    assert result.message == "Target has 12 fewer rows than source (1,988 of 2,000)"


def test_missing_and_duplicate_with_equal_counts():
    target = table()
    target[2] = target[5]
    rows, totals = run(table(), target)
    assert rows.status is Status.PASS
    assert totals.status is Status.FAIL
    assert ("amount", "sum") in failures(totals)


def test_changed_amount():
    target = table()
    target[4]["amount"] += Decimal("0.01")
    totals = run(table(), target)[1]
    assert totals.status is Status.FAIL
    assert totals.message == "amount: sum differs by 0.01"
    measure = next(m for m in totals.measures if (m.column, m.metric) == ("amount", "sum"))
    assert (measure.source_value, measure.target_value, measure.difference) == ("57.50", "57.51", "0.01")


def test_cut_off_text():
    target = table()
    target[4]["name"] = target[4]["name"][:4]
    totals = run(table(), target)[1]
    assert totals.status is Status.FAIL
    assert failures(totals) == {("name", "length")}


def test_shifted_time_zone():
    target = [{**row, "at": row["at"] + timedelta(hours=5, minutes=30)} for row in table()]
    totals = run(table(), target)[1]
    assert totals.status is Status.FAIL
    assert "at: min differs by 5 hours 30 minutes, max differs by 5 hours 30 minutes" in totals.message
    measure = next(m for m in totals.measures if (m.column, m.metric) == ("at", "min"))
    assert measure.source_value == "2024-01-01 01:00:00"
    assert measure.difference == "19800 seconds"


def test_dates_differ_in_days():
    column = pair("day", Family.DATE)
    totals = run([{"day": date(2024, 1, 2)}], [{"day": date(2024, 1, 1)}], [column])[1]
    assert totals.message == "day: min differs by 1 day, max differs by 1 day"


def test_both_sides_empty():
    rows, totals = run([], [])
    assert rows.status is Status.WARN
    assert rows.message == "Both sides have 0 rows, so nothing was compared"
    assert (totals.status, totals.message) == (Status.WARN, rows.message)


def test_both_sides_empty_does_not_hide_an_error():
    assert run([], [], columns=("nope",))[1].status is Status.ERROR


def test_hidden_values_leave_out_minimum_and_maximum():
    source = [{"amount": Decimal("918273.64")}, {"amount": Decimal("1.00")}, {"amount": None}]
    target = [{"amount": Decimal("918000.00")}, {"amount": Decimal("1.00")}, {"amount": None}]
    totals = run(source, target, [AMOUNT], show_values=False)[1]
    found = {m.metric: (m.source_value, m.target_value, m.difference) for m in totals.measures}
    assert found["min"] == ("number", "number", None)
    assert found["max"] == ("number", "number", "-273.64")
    assert found["sum"] == ("918274.64", "918001.00", "-273.64")
    assert found["nulls"] == ("1", "1", None)


def test_hidden_dates_and_nulls():
    column = pair("day", Family.DATE)
    totals = run([{"day": date(2024, 1, 2)}], [{"day": None}], [column], show_values=False)[1]
    assert [(m.source_value, m.target_value) for m in totals.measures][:2] == [("date", None)] * 2
    assert totals.message == "day: min is NULL in target, max is NULL in target, number of NULLs differs by 1"
    assert "2024" not in repr(totals.measures)


@pytest.mark.parametrize(
    ("target", "status"),
    [(100.001, Status.PASS), (101.0, Status.FAIL), (float("nan"), Status.FAIL), (float("inf"), Status.FAIL)],
)
def test_float_totals_use_the_tolerance(target, status):
    tolerance = Tolerance(absolute=Decimal("0.01"))
    assert run([{"x": 100.0}], [{"x": target}], [FLOATS], tolerance=tolerance)[1].status is status
    percent = Tolerance(percent=Decimal("0.5"))
    assert run([{"x": 100.0}], [{"x": target}], [FLOATS], tolerance=percent)[1].status is status


@pytest.mark.parametrize(("source", "target"), [(table(), []), ([], table())])
def test_one_side_empty(source, target):
    rows, totals = run(source, target)
    assert rows.status is Status.FAIL
    assert totals.status is Status.FAIL
    assert "sum is NULL in" in totals.message


def test_null_against_a_value_differs():
    totals = run([{"amount": None}], [{"amount": Decimal(0)}], [AMOUNT])[1]
    assert totals.status is Status.FAIL


def test_text_that_cannot_be_converted_is_not_a_null():
    totals = run([{"amount": None}], [{"amount": "n/a"}], [AMOUNT])[1]
    assert totals.status is Status.FAIL
    assert failures(totals) == {("amount", "nulls")}


def test_sums_larger_than_a_float_are_exact():
    big = Decimal("123456789012345678901234567890123456.00")
    totals = run([{"amount": big}], [{"amount": Decimal("123456789012345678901234567890123456.01")}], [AMOUNT])[1]
    assert totals.status is Status.FAIL
    assert totals.message.startswith("amount: sum differs by 0.01")


@pytest.mark.parametrize("tolerance", [Tolerance(absolute=Decimal("0.01")), Tolerance(percent=Decimal("0.5"))])
def test_tolerated_differences_are_still_stated(tolerance):
    target = table()
    target[4]["amount"] += Decimal("0.01")
    totals = run(table(), target, tolerance=tolerance)[1]
    assert totals.status is Status.PASS
    assert totals.message == "Totals match in 4 columns. Within tolerance: amount: sum differs by 0.01"
    assert totals.tolerance == str(tolerance)


def test_row_count_tolerance_states_the_difference():
    rows = run(table(1000), table(999), tolerance=Tolerance(percent=Decimal("0.5")))[0]
    assert rows.status is Status.PASS
    assert rows.message == "Target has 1 fewer row than source (999 of 1,000), within the tolerance of 0.5%"


def test_tolerance_does_not_apply_to_lengths():
    target = table()
    target[0]["name"] += "x"
    totals = run(table(), target, tolerance=Tolerance(absolute=Decimal(1000)))[1]
    assert totals.status is Status.FAIL


def test_severity_warn():
    rows, totals = run(table(), table(9), severity=Status.WARN)
    assert (rows.status, totals.status) == (Status.WARN, Status.WARN)


def test_the_worst_column_is_named_first():
    target = table()
    target[0]["amount"] += 50
    target[0]["id"] += 1
    assert run(table(), target)[1].message.startswith("amount: sum differs by 50.00")


FLOATS = pair("x", Family.FLOAT)


@pytest.mark.parametrize(
    ("source", "target", "status"),
    [
        ([1e15, 1.0], [1e15, 1.0 + 1e-6], Status.PASS),
        ([100.0], [100.001], Status.FAIL),
        ([float("nan")], [float("nan")], Status.PASS),
        ([float("nan")], [1.0], Status.FAIL),
        ([float("inf")], [float("inf")], Status.PASS),
        ([float("inf")], [1e300], Status.FAIL),
        ([1.0], [float("inf")], Status.FAIL),
        ([0.125], [-8.0], Status.FAIL),
    ],
)
def test_float_totals(source, target, status):
    totals = run([{"x": v} for v in source], [{"x": v} for v in target], [FLOATS])[1]
    assert totals.status is status


def test_float_totals_in_a_message():
    totals = run([{"x": 100_000.25}, {"x": 1.5}], [{"x": 22_246.75}, {"x": 1.5}], [FLOATS])[1]
    assert totals.message.startswith("x: sum differs by 77,753.5")


def as_text(kind, row):
    return tuple(None if value is None else str(value) for value in row)


def as_decimal(kind, row):
    return tuple(Decimal(value) if isinstance(value, int) else value for value in row)


@pytest.mark.parametrize("driver", [as_text, as_decimal])
def test_driver_types_compare_equal(driver):
    totals = read_totals(FakeSide(table()), FakeSide(table(), driver=driver), PAIRS, Window())
    assert check_totals(CheckSpec("totals"), totals, PAIRS, None, show_values=False).status is Status.PASS
    assert check_row_count(CheckSpec("row_count"), totals, None).status is Status.PASS


def test_both_sides_are_read_at_the_same_time():
    meet = threading.Barrier(2, timeout=5)

    def wait(side, kind):
        meet.wait()

    read_totals(FakeSide(table(), before_query=wait), FakeSide(table(), before_query=wait), PAIRS, Window())


def test_one_bad_column_does_not_hide_the_rest():
    error = RuntimeError("Conversion failed for value 'Zelda'")
    source = FakeSide(table(), broken=["amount"], error=error)
    target = table()
    target[0]["name"] = "x"
    totals = read_totals(source, FakeSide(target), PAIRS, Window())
    result = check_totals(CheckSpec("totals"), totals, PAIRS, None, show_values=False)
    assert result.status is Status.FAIL
    assert failures(result) == {("amount", "column"), ("name", "length")}
    assert next(m for m in result.measures if m.column == "amount").status is Status.ERROR
    assert "1 column couldn't be checked: amount (RuntimeError: Conversion failed" in result.message
    assert "Zelda" not in repr(result)
    assert totals.source[None, "rows"] == 10
    assert [len(query.metrics) for query in source.asked] == [14, 1, 4, 4, 2, 3]


def test_an_error_alone_is_not_a_pass():
    totals = read_totals(FakeSide(table(), broken=["amount"]), FakeSide(table()), PAIRS, Window())
    assert check_totals(CheckSpec("totals"), totals, PAIRS, None, show_values=False).status is Status.ERROR
    assert check_row_count(CheckSpec("row_count"), totals, None).status is Status.PASS


def test_a_failing_row_count_is_raised():
    def fail(side, kind):
        raise ConnectionError("gone")

    with pytest.raises(ConnectionError):
        read_totals(FakeSide(table(), before_query=fail), FakeSide(table()), PAIRS, Window())


def test_columns_limit_the_totals():
    target = table()
    target[0]["name"] = "x"
    assert run(table(), target, columns=("AMOUNT",))[1].status is Status.PASS


def test_unknown_column_is_an_error():
    totals = run(table(), table(), columns=("amount", "nope"))[1]
    assert totals.status is Status.ERROR
    assert "nope" in totals.message


def test_column_whose_totals_were_not_read_is_an_error():
    totals = read_totals(FakeSide(table()), FakeSide(table()), [ID], Window())
    assert check_totals(CheckSpec("totals"), totals, PAIRS, None, show_values=False).status is Status.ERROR


def test_no_columns_is_not_a_pass():
    assert run(table(), table(), [])[1].status is Status.WARN


def stale_case():
    return table()[:8], table()[:10]


def test_old_versions_of_changed_rows_warn():
    rows, totals = run(*stale_case(), changed_since=2)
    assert (rows.status, totals.status) == (Status.WARN, Status.WARN)
    assert "rows updated after the cut-off (2 source rows changed since)" in rows.message
    assert "Add keys and the rows check" in totals.message


@pytest.mark.parametrize("changed_since", [None, 0, 1])
def test_too_few_changed_rows_still_fail(changed_since):
    rows, totals = run(*stale_case(), changed_since=changed_since)
    assert (rows.status, totals.status) == (Status.FAIL, Status.FAIL)


def test_fewer_target_rows_are_never_explained():
    assert run(table(), table(9), changed_since=5)[0].status is Status.FAIL


def test_differences_extra_rows_cannot_cause_still_fail():
    source, target = stale_case()
    assert run(source, target, [NAME], changed_since=2)[1].status is Status.WARN
    target = [{**row, "at": row["at"] + timedelta(days=1)} for row in target]
    totals = run(source, target, [AT], changed_since=2)[1]
    assert totals.status is Status.FAIL
    assert {m.metric for m in totals.measures if m.status is Status.FAIL} == {"min"}


def test_the_cutoff_limits_what_is_counted():
    source, target = FakeSide(table()), FakeSide(table()[:5])
    limit = datetime(2024, 1, 1, 6)
    window = Window(source.dialect.before(AT.source, limit), target.dialect.before(AT.target, limit))
    totals = read_totals(source, target, PAIRS, window)
    assert check_row_count(CheckSpec("row_count"), totals, None).status is Status.PASS


def column_pair(name, source, target):
    return Pair(name, Column(name, source), Column(name, target), AMOUNT.how)


def number(native, scale=0, whole_max=999):
    return ColumnType(Family.NUMBER, native, scale=scale, whole_max=whole_max)


def text(native, length):
    return ColumnType(Family.TEXT, native, length=length)


def stamp(family, scale=0):
    return ColumnType(family, family.value, scale=scale)


def schema(*pairs, missing=(), extra=(), not_compared=(), **spec):
    return check_schema(CheckSpec("schema", **spec), Pairing(pairs, missing, extra, not_compared))


@pytest.mark.parametrize(
    ("source", "target", "status"),
    [
        (number("a", 2), number("b", 2), Status.PASS),
        (number("a", 2), number("b", 4, 9999), Status.PASS),
        (number("a", 4), number("b", 2), Status.FAIL),
        (number("a", 0, 9999), number("b", 0, 999), Status.FAIL),
        (text("varchar(50)", 50), text("string", None), Status.PASS),
        (text("varchar(50)", 50), text("varchar(20)", 20), Status.FAIL),
        (text("nvarchar(max)", None), text("varchar(20)", 20), Status.FAIL),
        (stamp(Family.TIMESTAMP, 7), stamp(Family.TIMESTAMP, 6), Status.PASS),
        (stamp(Family.TIMESTAMP, 6), stamp(Family.TIMESTAMP, 3), Status.FAIL),
        (stamp(Family.TIMESTAMP), stamp(Family.DATE), Status.FAIL),
        (stamp(Family.DATE), stamp(Family.TIMESTAMP, 6), Status.WARN),
        (number("int"), text("string", None), Status.WARN),
    ],
)
def test_schema_types(source, target, status):
    result = schema(column_pair("c", source, target))
    assert result.status is status
    assert len(result.measures) == (status is not Status.PASS)


def test_dropped_column():
    result = schema(missing=(Column("amount", number("decimal(9,2)")),), types="ignore")
    assert result.status is Status.FAIL
    assert result.message == "1 schema problem: amount is missing in target"
    assert result.measures[0].source_value == "decimal(9,2)"


def test_a_column_that_cannot_be_compared_warns():
    result = schema(not_compared=(("shape", "geography can't be compared"),))
    assert result.status is Status.WARN
    assert result.message == "1 schema problem: shape isn't compared: geography can't be compared"


@pytest.mark.parametrize(("types", "status"), [("fail", Status.FAIL), ("ignore", Status.PASS), ("warn", Status.WARN)])
def test_types_setting_replaces_the_outcomes(types, status):
    smaller = column_pair("c", number("a", 4), number("b", 2))
    assert schema(smaller, types=types).status is status
    assert schema(not_compared=(("g", "why"),), types=types).status is status


def test_extra_columns():
    extra = (Column("loaded_at", number("int")),)
    ignored = schema(extra=extra)
    assert ignored.status is Status.PASS
    assert ignored.message.endswith("1 extra column in target: loaded_at")
    assert schema(extra=extra, extra_columns="warn").status is Status.WARN
    assert schema(extra=extra, extra_columns="fail").status is Status.FAIL


def test_long_time_differences_are_said_in_two_units():
    late = datetime(2024, 1, 1) + timedelta(seconds=93_385_040, milliseconds=814)
    totals = run([{"at": datetime(2024, 1, 1)}], [{"at": late}], [AT])[1]
    assert "max differs by 1,080 days 20 hours" in totals.message
    assert next(m for m in totals.measures if m.metric == "max").difference == "93385040.814 seconds"


def guid():
    return ColumnType(Family.GUID, "uniqueidentifier")


def clock():
    return ColumnType(Family.TIME, "time(7)", scale=7)


@pytest.mark.parametrize(
    ("source", "target", "status"),
    [
        (guid(), text("string", None), Status.PASS),
        (guid(), text("varchar(36)", 36), Status.PASS),
        (guid(), text("varchar(35)", 35), Status.FAIL),
        (clock(), stamp(Family.TIMESTAMP, 6), Status.PASS),
        (clock(), text("string", None), Status.PASS),
        (clock(), number("int"), Status.WARN),
        (text("string", None), guid(), Status.WARN),
    ],
)
def test_types_a_lakehouse_does_not_have(source, target, status):
    assert schema(column_pair("c", source, target)).status is status


@pytest.mark.parametrize("target_rows", [1, 2])
def test_the_sum_of_a_single_value_is_hidden(target_rows):
    source = [{"amount": Decimal("918273.64")}]
    target = [{"amount": Decimal("918000.00")}] * target_rows
    totals = run(source, target, [AMOUNT], show_values=False)[1]
    total = next(m for m in totals.measures if m.metric == "sum")
    assert (total.source_value, total.target_value) == ("number", "number")
    assert "918273" not in repr(totals)
    shown_sum = next(m for m in run(source, target, [AMOUNT])[1].measures if m.metric == "sum")
    assert shown_sum.source_value == "918273.64"


def test_the_sum_of_a_single_boolean_is_hidden():
    flag = pair("flag", Family.BOOLEAN)
    totals = run([{"flag": True}], [{"flag": False}], [flag], show_values=False)[1]
    total = next(m for m in totals.measures if m.metric == "sum")
    assert (total.source_value, total.target_value) == ("true or false", "true or false")


def test_numbers_returned_as_text_or_decimals_read_the_same():
    def texts(kind, row):
        return tuple(None if value is None else str(value) for value in row)

    def decimals(kind, row):
        return tuple(Decimal(value) if isinstance(value, int) else value for value in row)

    totals = read_totals(FakeSide(table(), driver=texts), FakeSide(table(), driver=decimals), PAIRS, Window())
    assert check_row_count(CheckSpec("row_count"), totals, None).status is Status.PASS
    assert check_totals(CheckSpec("totals"), totals, PAIRS, None, show_values=True).status is Status.PASS


def schema_status(source: ColumnType, target: ColumnType) -> Status:
    pairing = Pairing((Pair("c", Column("c", source), Column("c", target), How(Family.NUMBER)),), (), (), ())
    return check_schema(CheckSpec("schema"), pairing).status


def test_a_copy_can_be_wider_than_the_source_it_came_from():
    text, moment = ColumnType(Family.TEXT, "string"), ColumnType(Family.TIMESTAMP, "timestamp", scale=6)
    short, seconds = ColumnType(Family.TEXT, "varchar(40)", length=40), ColumnType(Family.TIMESTAMP, "datetime2(0)")
    for source, target in ((text, short), (moment, seconds)):
        assert schema_status(source, target) is Status.FAIL
        assert schema_status(replace(source, widened=True), target) is Status.PASS
    large = sized("decimal(20,2)", 2, 10**18 - 1)
    assert schema_status(replace(large, widened=True), sized("decimal(10,2)", 2, 10**8 - 1)) is Status.FAIL


def sized(native, scale=0, whole_max=None):
    return ColumnType(Family.NUMBER, native, scale=scale, whole_max=whole_max)


@pytest.mark.parametrize(
    ("source", "target"),
    [
        (sized("numeric", scale=6), sized("decimal(38,2)", scale=2, whole_max=10**36 - 1)),
        (sized("decimal(38,10)", scale=10, whole_max=10**28 - 1), sized("numeric", scale=6)),
        (sized("numeric", scale=6), sized("numeric", scale=6)),
        (sized("tinyint(1)", whole_max=127), ColumnType(Family.BOOLEAN, "boolean")),
        (sized("tinyint(1) unsigned", whole_max=255), ColumnType(Family.BOOLEAN, "boolean")),
        (sized("bigint unsigned", whole_max=2**64 - 1), sized("decimal(20,0)", whole_max=10**20 - 1)),
    ],
)
def test_types_that_give_no_schema_warning(source, target):
    assert schema_status(source, target) is Status.PASS


def test_unsigned_64_bit_numbers_do_not_fit_in_bigint():
    source = sized("bigint unsigned", whole_max=18446744073709551615)
    assert schema_status(source, sized("bigint", whole_max=2**63 - 1)) is Status.FAIL


def test_other_small_integers_stored_as_boolean_still_warn():
    assert schema_status(sized("tinyint", whole_max=255), ColumnType(Family.BOOLEAN, "boolean")) is Status.WARN


def test_a_power_query_date_is_only_a_warning():
    source = ColumnType(Family.TIMESTAMP, "timestamp_ntz", widened=True, untyped=True)

    level, message = checks._type_problem(source, ColumnType(Family.DATE, "date"))

    assert level == "warn" and "date-times" in message
