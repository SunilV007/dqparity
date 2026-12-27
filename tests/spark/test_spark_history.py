"""History tables on real Spark: a right one passes, and each planted mistake is found and named."""

from __future__ import annotations

import pytest

import dqparity
from dqparity.model import Status

pytestmark = pytest.mark.spark

ROWS = "(1, 'Ann', 'Rome'), (2, 'Bob', 'Oslo'), (3, 'Cy', NULL), (5, 'Eve', 'Bern')"
NOW = f"SELECT * FROM VALUES {ROWS} AS t(id, name, city)"
# Customer 4 was deleted, and 5 came later.
VERSIONS = """
  (1, 'Ann', 'Paris', DATE'2026-01-01', DATE'2026-02-01', false), (1, 'Ann', 'Rome',  DATE'2026-02-01', NULL, true),
  (2, 'Bob', 'Oslo',  DATE'2026-01-01', NULL, true),
  (3, 'Cyd', 'Kyiv',  DATE'2026-01-01', DATE'2026-01-10', false),
  (3, 'Cy',  'Kyiv', DATE'2026-01-10', DATE'2026-03-01', false),
  (3, 'Cy',  NULL,    DATE'2026-03-01', NULL, true),
  (4, 'Dan', 'Lima',  DATE'2026-01-01', DATE'2026-02-15', false),
  (5, 'Eve', 'Bern',  DATE'2026-04-01', NULL, true)
"""
RIGHT = f"SELECT * FROM VALUES {VERSIONS} AS t(id, name, city, valid_from, valid_to, is_current)"
PERIODS = {"from": "valid_from", "to": "valid_to", "current": "is_current"}


@pytest.fixture(scope="module", autouse=True)
def customers(spark):
    spark.sql(NOW).createOrReplaceTempView("h_in")
    yield
    spark.catalog.dropTempView("h_in")


def check(spark, sql=RIGHT, history=PERIODS, **options):
    spark.sql(sql).createOrReplaceTempView("h_dim")
    steps = dqparity.transformations()
    steps["h_dim"] = dqparity.expect("h_in", keys="id", history=history, recheck=False, **options)
    run = dqparity.run(steps, spark=spark, verbose=False, raise_on_fail=False, results=False)
    return run, run.tables[0]


def with_change(where, **changed):
    """The right table with some columns changed in the rows that `where` finds."""
    names = ("id", "name", "city", "valid_from", "valid_to", "is_current")
    columns = (f"CASE WHEN {where} THEN {changed[n]} ELSE {n} END AS {n}" if n in changed else n for n in names)
    return f"SELECT {', '.join(columns)} FROM ({RIGHT})"


def more(row):
    return f"{RIGHT} UNION ALL SELECT {row}"


def broken(table):
    """The rules of the history check that don't hold, with the number of rows."""
    found = next(check for check in table.checks if check.check == "history")
    assert found.status is not Status.ERROR, found.message
    return {m.metric: int(m.target_value) for m in found.measures[1:] if m.status is not Status.PASS}


def test_a_right_history_passes(spark):
    run, table = check(spark)
    said = {c.check: (c.status.value, c.message) for c in table.checks}
    assert table.status is Status.PASS, said
    assert said["history"] == ("pass", "8 versions of 5 keys, 4 of them current")
    assert said["row_count"][1] == "4 rows, as expected: 4 in the input"
    assert table.not_compared == [] and table.mismatches == []
    assert "history" in dqparity.report.to_text(run)


@pytest.mark.parametrize(
    ("sql", "found", "kinds"),
    [
        # A new version was added, and the old one wasn't closed.
        (with_change("id = 1", valid_to="NULL", is_current="true"), {"one_current": 2, "overlap": 1}, None),
        # The old version was closed too late, or too early.
        (with_change("id = 1 AND valid_to IS NOT NULL", valid_to="DATE'2026-02-05'"), {"overlap": 1}, set()),
        (with_change("id = 1 AND valid_to IS NOT NULL", valid_to="DATE'2026-01-20'"), {"gap": 1}, set()),
        (with_change("name = 'Cyd'", valid_to="DATE'2025-12-01'"), {"order": 1, "gap": 1}, set()),
        (with_change("id = 2", valid_from="NULL"), {"start": 1}, set()),
        # The flag and the end contradict each other.
        (with_change("id = 4", is_current="true"), {"flag": 1}, {"extra_in_target"}),
        (with_change("id = 2", is_current="false"), {"flag": 1}, {"missing_in_target"}),
        # The deleted customer was never closed.
        (with_change("id = 4", valid_to="NULL", is_current="true"), {}, {"extra_in_target"}),
        # A change that never reached the history.
        (with_change("id = 2", city="'Bergen'"), {}, {"different"}),
        # A version without a change.
        (with_change("name = 'Cyd'", name="'Cy'"), {"unchanged": 1}, set()),
        (more("2, 'Bob', 'Oslo', DATE'2026-01-01', NULL, true"), {"one_current": 2, "overlap": 1}, None),
    ],
)
def test_each_planted_mistake_is_named(spark, sql, found, kinds):
    _, table = check(spark, sql)
    assert broken(table) == found
    assert table.status is (Status.WARN if found == {"unchanged": 1} else Status.FAIL)
    if kinds is not None:
        assert {m.kind for m in table.mismatches} - {"breaks_rule"} == kinds


def test_the_versions_and_the_deleted_key_are_explained(spark):
    _, table = check(spark, with_change("id = 4", valid_to="NULL", is_current="true"))
    (row,) = table.mismatches
    assert (row.keys, row.reason) == (
        {"id": "4"},
        "its key isn't in the input any more, so its last version should have been closed",
    )
    _, table = check(spark, with_change("id = 1 AND valid_to IS NOT NULL", valid_to="DATE'2026-01-20'"))
    (row,) = table.mismatches
    assert (row.keys, row.reason) == ({"id": "1", "valid_from": "2026-01-01"}, "the versions of a key leave no gap")
    _, table = check(spark, with_change("id = 2", is_current="false"))
    assert "the key has no current row" in [m.reason for m in table.mismatches]


def test_periods_may_end_just_before_the_next(spark):
    closed = f"SELECT id, name, city, valid_from, date_sub(valid_to, 1) AS valid_to, is_current FROM ({RIGHT})"
    _, table = check(spark, closed)
    message = table.checks[-1].message
    assert broken(table) == {"gap": 3} and "set step to 1d" in message
    _, table = check(spark, closed, {**PERIODS, "step": "1d"})
    assert table.status is Status.PASS, message
    times = (
        "SELECT id, name, city, CAST(valid_from AS TIMESTAMP) AS valid_from, is_current, "
        f"CAST(valid_to AS TIMESTAMP) - INTERVAL '1' MILLISECOND AS valid_to FROM ({RIGHT})"
    )
    _, table = check(spark, times)
    assert "set step to 1ms" in table.checks[-1].message
    _, table = check(spark, times, {**PERIODS, "step": "1ms"})
    assert table.status is Status.PASS, table.checks


def test_other_ways_to_mark_the_current_row(spark):
    flags = (
        f"SELECT id, name, city, valid_from, valid_to, CASE WHEN is_current THEN 'Y' ELSE 'N' END AS f FROM ({RIGHT})"
    )
    _, table = check(spark, flags, {**PERIODS, "current": "f = 'Y'"}, ignore="f")
    assert table.status is Status.PASS, table.checks
    _, table = check(spark, flags, {**PERIODS, "current": "f"})
    assert "Give a condition in its place, such as f = 'Y'" in table.checks[-1].message
    # Without a flag, a version without an end is the current one. An end far away stands for none.
    for end, given in (("9999-12-31", {}), ("2999-12-31", {"end": "2999-12-31"})):
        ends = f"SELECT id, name, city, valid_from, coalesce(valid_to, DATE'{end}') AS valid_to FROM ({RIGHT})"
        _, table = check(spark, ends, {"from": "valid_from", "to": "valid_to", **given})
        assert table.status is Status.PASS, table.checks


def test_a_key_may_come_back(spark):
    back = more("4, 'Dan', 'Lima', DATE'2026-05-01', DATE'2026-06-01', false")
    assert broken(check(spark, back)[1]) == {"gap": 1}
    assert check(spark, back, {**PERIODS, "gaps": "warn"})[1].status is Status.WARN
    assert check(spark, back, {**PERIODS, "gaps": "ignore"})[1].status is Status.PASS


def test_the_start_can_be_compared_and_rules_look_at_every_version(spark):
    spark.sql(f"SELECT *, DATE'2026-02-01' AS changed_on FROM ({NOW}) WHERE id = 1").createOrReplaceTempView("h_one")
    one = f"SELECT * FROM ({RIGHT}) WHERE id = 1"
    spark.sql(one).createOrReplaceTempView("h_dim")
    steps = dqparity.transformations()
    steps["h_dim"] = dqparity.expect(
        "h_one",
        keys="id",
        history=PERIODS,
        columns={"valid_from": "changed_on"},
        recheck=False,
        rules=dqparity.rules(allowed={"city": ["Rome"]}),
    )
    run = dqparity.run(steps, spark=spark, verbose=False, raise_on_fail=False, results=False)
    said = {c.check: c for c in run.tables[0].checks}
    assert said["rows"].status is Status.PASS and said["history"].status is Status.PASS
    assert said["rules"].measures[1].target_value == "1"  # Paris, in the old version


def test_wrong_columns_are_explained(spark):
    _, table = check(spark, history={"from": "valid_form", "to": "valid_to"})
    assert (
        "history.from names valid_form, which isn't a column of the table. Did you mean valid_from?"
        in table.checks[-1].message
    )
    _, table = check(spark, history={"from": "name", "to": "valid_to"})
    assert table.status is Status.ERROR and "history.from names name" in table.checks[-1].message
