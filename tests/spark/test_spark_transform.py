"""Transformations on real Spark: a correct one passes, and each planted mistake is found and named."""

from __future__ import annotations

import re

import pytest

import dqparity
from dqparity.model import Status

pytestmark = pytest.mark.spark

RAW = """
SELECT * FROM VALUES
  (1, 'Ann',  'Lee',   'ann@x.com ',  '10.50', DATE'2026-01-01', false, false, 'a'),
  (1, 'Ann',  'Leigh', 'ann@x.com',   '12.00', DATE'2026-02-01', false, false, 'b'),
  (2, 'Bob',  'Ray',   'BOB@x.com',   '7.25',  DATE'2026-01-05', false, false, 'c'),
  (3, 'Test', 'User',  't@x.com',     '1.00',  DATE'2026-01-06', true,  false, 'd'),
  (4, 'Cy',   'Old',   'cy@x.com',    '3.00',  DATE'2026-01-01', false, false, 'e'),
  (4, 'Cy',   'Old',   'cy@x.com',    '3.00',  DATE'2026-03-01', false, true,  'f'),
  (5, 'Di',   NULL,    NULL,          NULL,    DATE'2026-01-09', NULL,  false, 'g'),
  (6, 'Eve',  'Fox',   'eve@x.com',   '99.99', NULL,             false, false, 'h')
AS t(id, first_name, last_name, email, amount, updated_at, is_test, is_deleted, batch)
"""
RIGHT = """
SELECT id AS customer_id, concat_ws(' ', first_name, last_name) AS full_name, lower(trim(email)) AS email,
       CAST(amount AS DECIMAL(10,2)) AS amount, updated_at, current_timestamp() AS loaded_at
FROM (SELECT *, row_number() OVER (PARTITION BY id ORDER BY updated_at DESC NULLS LAST) AS n
      FROM t_raw WHERE is_test = false) WHERE n = 1 AND is_deleted = false
"""
EXPECTED = {
    "where": {"test customers": "is_test = false"},
    "keys": ["customer_id"],
    "keep_latest": "updated_at",
    "where_latest": "is_deleted = false",
    "columns": {
        "customer_id": "id",
        "full_name": "concat_ws(' ', first_name, last_name) -- as shown in the shop",
        "email": "lower(trim(email))",
        "amount": "CAST(amount AS DECIMAL(10,2))",
    },
}


@pytest.fixture(scope="module", autouse=True)
def raw(spark):
    spark.sql(RAW).createOrReplaceTempView("t_raw")
    yield
    spark.catalog.dropTempView("t_raw")


def check(spark, sql, *, metrics="full", source="t_raw", **changes):
    """Check one table, made by `sql`, against what it should hold."""
    spark.sql(sql).createOrReplaceTempView("t_clean")
    tables = dqparity.transformations()
    tables["t_clean"] = dqparity.expect(source, **{**EXPECTED, "recheck": False, **changes})
    run = dqparity.run(tables, metrics=metrics, spark=spark, verbose=False, raise_on_fail=False, results=False)
    return run, run.tables[0]


def said(table, kind):
    return next(check.message for check in table.checks if check.check == kind)


def test_a_right_transformation_passes_and_every_row_is_accounted_for(spark):
    _, table = check(spark, RIGHT)
    assert table.status is Status.PASS, [(c.check, c.message) for c in table.checks]
    assert [c.check for c in table.checks] == ["schema", "row_count", "duplicates", "totals", "rows"]
    # 8 rows: 3 is a test customer and 5 isn't known to be none; 1 and 4 have an older version; 4 was deleted.
    assert (table.rows_in, [count for _, count in table.removed]) == (8, [2, 2, 1])
    assert said(table, "row_count") == (
        '3 rows, as expected: 8 in the input, 2 removed by the filter "test customers", 2 removed by keeping only the '
        'newest row by updated_at, 1 removed by the filter "is_deleted = false" on the newest rows'
    )
    assert "1 column isn't validated, because expect.columns doesn't say what it holds: loaded_at" in said(
        table, "schema"
    )
    assert dict(table.not_compared) == {
        "loaded_at": "not in the input, and expect.columns doesn't say what it holds",
        "batch": "only in the input",
    }


def test_a_filter_that_was_forgotten(spark):
    run, table = check(spark, RIGHT.replace("WHERE is_test = false", ""))
    assert table.status is Status.FAIL
    reasons = {tuple(m.keys.values()): m.reason for m in table.mismatches}
    assert reasons == {
        ("3",): 'should have been removed by the filter "test customers"',
        ("5",): 'should have been removed by the filter "test customers"',
    }
    assert "5 rows, 2 more than the 3 expected: 8 in the input" in said(table, "row_count")
    page = dqparity.runner.page.to_page(run)
    assert (
        re.search("Transformations in (Fabric|Databricks)", page)
        and "Where the rows went" in page
        and "Difference" in page
    )
    assert not any(chr(code) in page for code in range(0x10FFF9, 0x10FFFE))


def test_an_old_version_kept_in_place_of_the_newest(spark):
    _, table = check(spark, RIGHT.replace("updated_at DESC NULLS LAST", "updated_at ASC NULLS LAST"))
    found = {next(iter(m.keys.values())): (m.kind, m.reason) for m in table.mismatches}
    older = "should have been removed by keeping only the newest row by updated_at"
    assert found == {"1": ("different", older), "4": ("extra_in_target", older)}
    assert f"2 sampled rows {older}" in said(table, "rows")


def test_every_version_kept(spark):
    _, table = check(spark, RIGHT.replace("n = 1 AND ", ""))
    assert said(table, "duplicates").startswith("Target has 1 more repeated")
    kinds = {next(iter(m.keys.values())): m.kind for m in table.mismatches}
    assert kinds == {"1": "duplicate_in_target", "4": "extra_in_target"}
    assert all("keeping only the newest row" in m.reason for m in table.mismatches)


def test_a_wrong_calculation_names_the_column(spark):
    _, table = check(
        spark, RIGHT.replace("concat_ws(' ', first_name, last_name)", "concat_ws(' ', last_name, first_name)")
    )
    assert {m.column for m in table.mismatches} == {"full_name"} and len(table.mismatches) == 3
    assert [c.status.value for c in table.checks] == ["pass", "pass", "pass", "pass", "fail"]


def test_a_lost_row_and_a_row_from_nowhere(spark):
    extra = "SELECT 77, 'New One', 'n@x.com', CAST(1 AS DECIMAL(10,2)), DATE'2026-01-01', current_timestamp()"
    _, table = check(spark, f"SELECT * FROM ({RIGHT}) WHERE customer_id <> 2 UNION ALL {extra}")
    found = {next(iter(m.keys.values())): (m.kind, m.reason) for m in table.mismatches}
    assert found == {
        "2": ("missing_in_target", None),
        "77": ("extra_in_target", "no row of the input gives this one"),
    }


def test_an_expected_column_that_is_missing(spark):
    _, table = check(spark, f"SELECT customer_id, email, amount, updated_at, loaded_at FROM ({RIGHT})")
    assert "full_name is missing in target" in said(table, "schema")


def test_ties_are_named_when_the_rows_differ(spark):
    tied = (
        "SELECT * FROM t_raw UNION ALL SELECT 2, 'Rob', 'Ray', 'b@x.com', '7.25', DATE'2026-01-05', false, false, 'z'"
    )
    spark.sql(tied).createOrReplaceTempView("t_tied")
    outcomes = set()
    for name in ("Bob", "Rob"):
        made = RIGHT.replace(
            "t_raw WHERE is_test = false", f"t_tied WHERE is_test = false AND NOT (id = 2 AND first_name <> '{name}')"
        )
        _, table = check(spark, made, source="t_tied")
        rows = said(table, "rows")
        outcomes.add("1 key has several newest rows that differ" in rows)
    assert outcomes == {True, False}  # one of the two is picked, always the same


def test_distinct_and_a_plain_copy_of_the_other_columns(spark):
    spark.sql("SELECT * FROM VALUES (1,'a'),(1,'a'),(2,'b') AS t(id, name)").createOrReplaceTempView("t_twice")
    made = "SELECT DISTINCT * FROM t_twice"
    plain = {"keys": ["id"], "keep_latest": None, "where": None, "where_latest": None, "columns": None}
    _, table = check(spark, made, source="t_twice", distinct=True, **plain)
    assert table.status is Status.PASS and table.removed == (("leaving out repeated rows", 1),)
    _, table = check(spark, made, source="t_twice", **plain)
    assert table.status is Status.FAIL


@pytest.mark.parametrize("wanted", ["row_count", "duplicates", "sum", "rows"])
def test_one_metric_alone(spark, wanted):
    _, table = check(spark, RIGHT, metrics=wanted)
    assert table.status is Status.PASS and len(table.checks) == 1


def test_a_saved_file_gives_the_same_result(spark, tmp_path):
    spark.sql(RIGHT).createOrReplaceTempView("t_clean")
    tables = dqparity.transformations({"t_clean": dqparity.expect("t_raw", **EXPECTED)})
    path = tmp_path / "silver" / "transformations.yml"
    tables.save(path)
    run = dqparity.run(path, spark=spark, verbose=False, results=False)
    assert run.passed and run.tables[0].rows_in == 8


def test_an_expression_that_spark_cannot_read_is_an_error_not_a_pass(spark):
    _, table = check(spark, RIGHT, columns={**EXPECTED["columns"], "full_name": "no_such_column"})
    assert table.status is Status.ERROR
