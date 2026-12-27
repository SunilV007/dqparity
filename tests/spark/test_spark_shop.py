"""A shop with two sources, from raw to summed tables: right ones pass, and each planted mistake is found and named."""

from __future__ import annotations

import pytest

import dqparity
from dqparity.errors import ConfigError
from dqparity.model import Status

pytestmark = pytest.mark.spark

VIEWS = {
    "s_erp": """SELECT CAST(id AS INT) AS kunde, concat('Name ', id) AS name, DATE'2026-01-01' AS changed
                FROM range(1, 41)""",
    # 31 to 40 are in both, and newer here. 70 is a test customer.
    "s_crm": """SELECT CAST(id AS INT) AS customer_id, concat('Name ', id, ' new') AS name,
                DATE'2026-02-01' AS changed, id = 70 AS is_test FROM range(31, 71)""",
    # 5 orders of customer 99, who isn't known, and 3 without a customer
    "s_orders": """SELECT CAST(id AS INT) AS order_id,
                CASE WHEN id > 197 THEN NULL WHEN id > 192 THEN 99 ELSE CAST(1 + id % 60 AS INT) END AS customer_id,
                CAST(id * 1.10 AS DECIMAL(10,2)) AS amount, CAST(id AS DOUBLE) / 7 AS weight,
                DATE_ADD(DATE'2026-01-01', CAST(id % 90 AS INT)) AS ordered_on, id % 50 = 0 AS cancelled
                FROM range(1, 201)""",
}
PARTS = {
    "erp": "SELECT kunde AS customer_id, name, changed FROM s_erp",
    "crm": "SELECT customer_id, name, changed FROM s_crm WHERE NOT is_test",
}
NEWEST = """SELECT customer_id, name AS full_name, changed FROM
            (SELECT *, row_number() OVER (PARTITION BY customer_id ORDER BY changed DESC) AS n FROM ({})) WHERE n = 1"""
CUSTOMERS = NEWEST.format(" UNION ALL ".join(PARTS.values()))
ORDERS = "SELECT o.order_id, o.customer_id, o.amount, c.full_name FROM s_orders o {} JOIN {} c USING (customer_id)"
MONTHS = """SELECT CAST(date_trunc('month', ordered_on) AS DATE) AS month, 
            CAST(sum(amount) AS DECIMAL(12,2)) AS revenue, CAST(count(*) AS INT) AS orders, sum(weight) AS weight
            FROM s_orders WHERE {} GROUP BY 1"""

UNION = {
    "union": {
        "erp": {"table": "s_erp", "columns": {"customer_id": "kunde"}},
        "crm": {"table": "s_crm", "where": {"test customers": "NOT is_test"}},
    },
    "keys": "customer_id",
    "keep_latest": "changed",
    "columns": {"full_name": "name"},
}
JOIN = {
    "source": "s_orders",
    "join": {"c": {"table": "s_customers", "on": "customer_id"}},
    "keys": "order_id",
    "columns": {"full_name": "c.full_name"},
}
SUMS = {
    "source": "s_orders",
    "where": {"cancelled orders": "NOT cancelled"},
    "group_by": {"month": "CAST(date_trunc('month', ordered_on) AS DATE)"},
    "totals": {"revenue": "sum(amount)", "orders": "count(*)", "weight": "sum(weight)"},
}


@pytest.fixture(scope="module", autouse=True)
def shop(spark):
    made = {**VIEWS, "s_customers": CUSTOMERS}
    for name, sql in made.items():
        spark.sql(sql).createOrReplaceTempView(name)
    yield
    for name in (*made, "s_made", "s_twice"):
        spark.catalog.dropTempView(name)


def check(spark, sql, expected, **changes):
    spark.sql(sql).createOrReplaceTempView("s_made")
    steps = dqparity.transformations({"s_made": dqparity.expect(**{"recheck": False, **expected, **changes})})
    run = dqparity.run(steps, spark=spark, verbose=False, raise_on_fail=False, results=False)
    table = run.tables[0]
    return table, {check.check: check.message for check in table.checks}


def everything(table):
    return [(check.check, check.status.value, check.message) for check in table.checks]


def reasons(table):
    return {mismatch.reason for mismatch in table.mismatches}


# Several sources


def test_a_right_union_passes(spark):
    table, said = check(spark, CUSTOMERS, UNION)
    assert table.status is Status.PASS, everything(table)
    assert said["row_count"] == (
        "69 rows, as expected: 80 in the input (40 from erp, 40 from crm), "
        '1 removed by the filter "test customers" on crm, 10 removed by keeping only the newest row by changed'
    )
    assert table.parts == (("erp", 40), ("crm", 40))
    assert table.inputs == ("s_erp", "s_crm")


def test_a_source_that_was_left_out(spark):
    table, said = check(spark, NEWEST.format(PARTS["erp"]), UNION)
    assert table.status is Status.FAIL
    assert "29 sampled rows came from crm" in said["rows"]
    assert "crm gives 39 rows, and as many are missing or older: it was probably left out" in said["rows"]


def test_a_source_that_was_loaded_twice(spark):
    union = {"union": ["s_part1", "s_part2"], "keys": "id"}
    for number, start in ((1, 1), (2, 100)):
        spark.sql(f"SELECT id, id * 2 AS v FROM range({start}, {start + 20 + number})").createOrReplaceTempView(
            f"s_part{number}"
        )
    both = "SELECT * FROM s_part1 UNION ALL SELECT * FROM s_part2"
    table, _ = check(spark, both, union)
    assert table.status is Status.PASS, everything(table)
    table, said = check(spark, f"{both} UNION ALL SELECT * FROM s_part2", union)
    assert table.status is Status.FAIL
    assert "s_part2 gives 22 rows, and as many are repeated: it was probably loaded twice" in said["rows"]


def test_a_filter_of_one_source_that_was_forgotten(spark):
    table, _ = check(spark, CUSTOMERS.replace("WHERE NOT is_test", ""), UNION)
    assert reasons(table) == {'should have been removed by the filter "test customers" on crm'}


def test_the_older_of_two_sources_won(spark):
    table, _ = check(spark, CUSTOMERS.replace("changed DESC", "changed ASC"), UNION)
    assert reasons(table) == {"should have been removed by keeping only the newest row by changed"}
    assert len(table.mismatches) == 10


# Joins


def test_a_right_join_passes(spark):
    table, said = check(spark, ORDERS.format("LEFT", "s_customers"), JOIN)
    assert table.status is Status.PASS, everything(table)
    assert said["row_count"] == (
        "200 rows, as expected: 200 in the input. 200 kept, of them 8 without a match in s_customers"
    )
    assert table.inputs == ("s_orders", "s_customers")


def test_an_inner_join_that_drops_rows(spark):
    table, said = check(spark, ORDERS.format("INNER", "s_customers"), JOIN)
    assert table.status is Status.FAIL
    assert "8 sampled rows found no match in s_customers, and an inner join drops such rows" in said["rows"]


def test_an_inner_join_that_is_meant(spark):
    inner = {**JOIN, "join": {"c": {"table": "s_customers", "on": "customer_id = c.customer_id", "how": "inner"}}}
    table, _ = check(spark, ORDERS.format("INNER", "s_customers"), inner)
    assert table.status is Status.PASS, everything(table)
    assert table.removed == (("the inner join with s_customers, which has no match", 8),)
    table, _ = check(spark, ORDERS.format("LEFT", "s_customers"), inner)
    assert reasons(table) == {"should have been removed by the inner join with s_customers, which has no match"}


def test_a_join_that_repeats_rows(spark):
    again = "SELECT * FROM s_customers UNION ALL SELECT * FROM s_customers WHERE customer_id = 7"
    spark.sql(again).createOrReplaceTempView("s_twice")
    # Written from the right table, and made from one with a customer twice
    table, _ = check(spark, ORDERS.format("LEFT", "s_twice"), JOIN)
    assert table.status is Status.FAIL
    assert {mismatch.kind for mismatch in table.mismatches} == {"duplicate_in_target"}
    assert reasons(table) == {"probably came out of a join several times"}
    # The rule itself names the table with the repeated customer, so both sides agree, and it is still wrong
    twice = {**JOIN, "join": {"c": {"table": "s_twice", "on": "customer_id"}}}
    for metrics in ("full", ["duplicates"]):
        spark.sql(ORDERS.format("LEFT", "s_twice")).createOrReplaceTempView("s_made")
        steps = dqparity.transformations({"s_made": dqparity.expect(**twice, recheck=False)})
        run = dqparity.run(steps, metrics=metrics, spark=spark, verbose=False, raise_on_fail=False, results=False)
        assert run.tables[0].status is Status.FAIL
        assert "The join with s_twice finds several rows for one row of the input, which adds 4 rows" in " ".join(
            check.message for check in run.tables[0].checks
        )
    twice["join"]["c"]["many"] = True
    table, _ = check(spark, ORDERS.format("LEFT", "s_twice"), {**twice, "keys": None})
    assert table.status is Status.PASS, everything(table)


def test_a_wrong_column_of_the_joined_table(spark):
    sql = ORDERS.format("LEFT", "s_customers").replace("c.full_name", "upper(c.full_name) AS full_name")
    table, said = check(spark, sql, JOIN)
    assert table.status is Status.FAIL and "full_name" in said["rows"]


def test_a_column_that_only_the_joined_table_has_is_hinted_at(spark):
    table, _ = check(spark, ORDERS.format("LEFT", "s_customers"), {**JOIN, "columns": None})
    assert "c has it: add full_name: c.full_name" in dict(table.not_compared)["full_name"]


def test_a_join_named_like_a_column_is_refused(spark):
    table, said = check(
        spark, "SELECT * FROM s_orders", {**JOIN, "join": {"amount": {"table": "s_customers", "on": "customer_id"}}}
    )
    assert table.status is Status.ERROR and "has the name of a column" in said["setup"]


# Summed tables


def test_right_totals_pass(spark):
    table, said = check(spark, MONTHS.format("NOT cancelled"), SUMS)
    assert table.status is Status.PASS, everything(table)
    assert said["row_count"] == (
        '3 rows, as expected: 200 in the input, 4 removed by the filter "cancelled orders", summed into 3 groups'
    )


def test_totals_that_include_rows_they_should_not(spark):
    table, said = check(spark, MONTHS.format("true"), SUMS)
    wrong = 'In 3 sampled rows the table includes the rows that should be removed by the filter "cancelled orders"'
    assert wrong in said["rows"]
    assert table.status is Status.FAIL
    assert all(
        'includes the rows that should be removed by the filter "cancelled orders"' in m.reason
        for m in table.mismatches
    )
    revenue = next(m for m in table.mismatches if m.column == "revenue")
    assert revenue.source_value and "higher in target" in revenue.reason, revenue


def test_a_missing_and_an_extra_group(spark):
    late = "NOT cancelled AND ordered_on < DATE'2026-03-01'"
    table, _ = check(spark, MONTHS.format(late), SUMS)
    assert [(m.kind, m.keys) for m in table.mismatches] == [("missing_in_target", {"month": "2026-03-01"})]
    more = MONTHS.format("NOT cancelled") + " UNION ALL SELECT DATE'2031-01-01', 5, 1, 0.5"
    table, _ = check(spark, more, SUMS)
    assert [(m.kind, m.reason) for m in table.mismatches] == [
        ("extra_in_target", "no row of the input is in this group")
    ]


def test_a_total_that_is_off_and_a_tolerance(spark):
    off = MONTHS.format("NOT cancelled").replace("sum(amount) AS", "sum(amount) + 0.01 AS")
    table, _ = check(spark, off, SUMS)
    assert table.status is Status.FAIL and {m.column for m in table.mismatches} == {"revenue"}
    table, said = check(spark, off, SUMS, tolerance=0.01)
    assert table.status is Status.PASS, everything(table)
    assert "numbers of 3 rows are off by no more than allowed" in said["rows"]
    table, _ = check(spark, off, SUMS, tolerance=0.005)
    assert table.status is Status.FAIL


def test_the_last_digits_of_floats_are_no_difference(spark):
    noisy = MONTHS.format("NOT cancelled").replace("sum(weight) AS", "sum(weight) * 1.0000000000001D AS")
    table, _ = check(spark, noisy, SUMS)
    assert table.status is Status.PASS, everything(table)


def test_totals_of_a_join_that_lost_rows(spark):
    by_name = """SELECT coalesce(c.full_name, 'unknown') AS name, count(*) AS orders
                 FROM s_orders o {} JOIN s_customers c USING (customer_id) GROUP BY 1"""
    expected = {
        "source": "s_orders",
        "join": {"c": {"table": "s_customers", "on": ["customer_id"]}},
        "group_by": {"name": "coalesce(c.full_name, 'unknown')"},
        "totals": {"orders": "count(*)"},
    }
    table, _ = check(spark, by_name.format("LEFT"), expected)
    assert table.status is Status.PASS, everything(table)
    table, _ = check(spark, by_name.format("INNER"), expected)
    assert [(m.kind, m.reason) for m in table.mismatches] == [
        ("missing_in_target", "leaves out the rows without a match in s_customers")
    ]


# One run from the source to the totals


def test_one_run_starts_at_the_first_wrong_table(spark):
    try:
        spark.sql("SELECT * FROM s_orders WHERE order_id <> 5").createOrReplaceGlobalTempView("orders")
    except Exception:
        pytest.skip("this Spark has no global temporary views")
    spark.sql("SELECT order_id, amount FROM global_temp.orders").createOrReplaceGlobalTempView("clean")
    total = "SELECT order_id % 2 AS odd, sum(amount) AS a FROM global_temp.clean GROUP BY 1"
    spark.sql(total).createOrReplaceGlobalTempView("total")
    load = {
        "name": "load",
        "source": {"table": "s_orders"},
        "target": {"table": "global_temp.orders"},
        "keys": ["order_id"],
        "recheck": False,
    }
    steps = dqparity.transformations()
    steps["global_temp.total"] = dqparity.expect(
        "global_temp.clean", group_by={"odd": "order_id % 2"}, totals={"a": "sum(amount)"}
    )
    steps["global_temp.clean"] = dqparity.expect(query="SELECT * FROM `global_temp`.orders", keys="order_id")
    try:
        run = dqparity.run([load, steps], spark=spark, verbose=False, raise_on_fail=False, results=False)
    finally:
        for name in ("orders", "clean", "total"):
            spark.catalog.dropGlobalTempView(name)
    found = {table.name: (table.step, table.status, table.broken_inputs) for table in run.tables}
    assert found == {
        "load": (1, Status.FAIL, ()),
        "global_temp.clean": (2, Status.PASS, ("global_temp.orders",)),
        "global_temp.total": (3, Status.PASS, ("global_temp.orders",)),
    }
    page = dqparity.runner.page.to_page(run)
    steps_named = ("Step 1: loaded from the source", "Step 2: transformed", "Step 3: transformed")
    order = [page.index(text) for text in steps_named]
    assert order == sorted(order)
    assert "Everything matches. It is made from global_temp.orders, which didn&#x27;t pass: look there first" in page
    text = dqparity.report.to_text(run)
    assert text.index("Step 1") < text.index("Step 2") < text.index("Step 3")


def test_a_table_given_twice_is_refused(spark):
    steps = dqparity.transformations({"s_made": dqparity.expect("s_orders")})
    with pytest.raises(ConfigError, match="checked twice"):
        dqparity.run([steps, steps], spark=spark)
