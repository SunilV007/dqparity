"""Rules on real Spark: right data keeps them, and each planted error is found, counted and shown."""

from __future__ import annotations

import pytest

import dqparity
from dqparity.model import Status

pytestmark = pytest.mark.spark

SALES = """
SELECT CAST(id AS INT) AS sale_id, CAST(id % 3 AS INT) AS customer_id, CAST(id * 1.5 AS DECIMAL(10,2)) AS amount,
       CAST(id AS DOUBLE) AS weight, element_at(array('paid', 'open'), CAST(id % 2 AS INT) + 1) AS status,
       DATE'2026-01-01' + CAST(id AS INT) AS ordered_on, DATE'2026-01-03' + CAST(id AS INT) AS shipped_on,
       TIMESTAMP'2026-01-31 23:30:00' AS paid_at, current_timestamp() - INTERVAL 3 HOURS AS loaded_at
FROM range(10)
"""
RULES = {
    "unique": "sale_id",
    "not_null": ["sale_id", "amount"],
    "allowed": {"status": ["paid", "open"], "customer_id": [0, 1, 2]},
    "between": {
        "amount": [0, 100],
        "weight": [0, None],
        "ordered_on": ["2026-01-01", "2026-01-10"],
        "paid_at": ["2026-01-01", "2026-01-31"],
    },
    "refers_to": {"customer_id": "r_customers.id"},
    "conditions": {"ships after the order": "shipped_on >= ordered_on -- in the shop's own days"},
    "fresh": {"loaded_at": "1d"},
}


@pytest.fixture(scope="module", autouse=True)
def customers(spark):
    spark.sql("SELECT CAST(id AS STRING) AS code, id FROM range(3)").createOrReplaceTempView("r_customers")
    yield
    spark.catalog.dropTempView("r_customers")


def check(spark, sql=SALES, *, changed=None, given=None, **options):
    """Check the rules of a table made by `sql`, with columns changed for some rows."""
    if changed:
        sql = _replace(spark, sql, changed)
    spark.sql(sql).createOrReplaceTempView("r_sales")
    steps = dqparity.transformations({"r_sales": dqparity.rules(**(given or RULES), **options)})
    run = dqparity.run(steps, spark=spark, verbose=False, raise_on_fail=False, results=False)
    return run, run.tables[0], run.tables[0].checks[0]


def _replace(spark, sql, changed):
    names = spark.sql(sql).columns
    return f"SELECT {', '.join(f'{changed.get(name, name)} AS {name}' for name in names)} FROM ({sql})"


def broken(found):
    return {m.message.split(" (")[0]: m.target_value for m in found.measures[1:] if m.status is not Status.PASS}


def test_right_data_keeps_every_rule(spark):
    run, table, found = check(spark)
    assert (table.status, found.message) == (Status.PASS, "All 12 rules hold for 10 rows")
    assert (table.compared, table.metrics, table.mismatches, len(table.checks)) == (False, (), [], 1)
    assert run.passed and "PASS   r_sales  10 rows" in dqparity.report.to_text(run)


@pytest.mark.parametrize(
    ("changed", "rule", "rows"),
    [
        ({"sale_id": "CASE WHEN sale_id = 4 THEN 3 ELSE sale_id END"}, "sale_id is unique", "2"),
        ({"amount": "CASE WHEN sale_id < 3 THEN NULL ELSE amount END"}, "amount always has a value", "3"),
        ({"status": "CASE WHEN sale_id = 1 THEN 'Paid' ELSE status END"}, "status is one of paid, open", "1"),
        ({"amount": "CASE WHEN sale_id = 1 THEN -0.01 ELSE amount END"}, "amount is between 0 and 100", "1"),
        ({"weight": "CASE WHEN sale_id = 1 THEN double('NaN') ELSE weight END"}, "weight is at least 0", "1"),
        ({"ordered_on": "DATE'2025-12-31'"}, "ordered_on is between 2026-01-01 and 2026-01-10", "10"),
        ({"paid_at": "TIMESTAMP'2026-02-01 00:00:00'"}, "paid_at is between 2026-01-01 and 2026-01-31", "10"),
        ({"shipped_on": "DATE'2026-01-01' - 1"}, "ships after the order", "10"),
        ({"loaded_at": "loaded_at - INTERVAL 5 DAYS"}, "the newest loaded_at is at most 1 day old", "0"),
    ],
)
def test_each_planted_error_breaks_its_rule_only(spark, changed, rule, rows):
    _, table, found = check(spark, changed=changed)
    assert (table.status, broken(found)) == (Status.FAIL, {rule: rows})
    assert found.message.startswith("1 of 12 rules doesn't hold: ")


def test_a_lost_reference_names_the_rows_and_hides_the_value(spark):
    changed = {"customer_id": "CASE WHEN sale_id IN (2, 5) THEN 7 ELSE customer_id END"}
    given = {"unique": "sale_id", "refers_to": {"customer_id": "r_customers.id"}}
    _, table, found = check(spark, changed=changed, given=given)
    assert found.message == (
        "1 of 2 rules doesn't hold: customer_id is in r_customers.id: broken by 2 rows (1 value isn't there)"
    )
    assert [(m.kind, m.keys, m.column, m.target_value, m.reason) for m in table.mismatches] == [
        ("breaks_rule", {"sale_id": key}, "customer_id", "number", "customer_id is in r_customers.id")
        for key in ("2", "5")
    ]
    _, table, _ = check(spark, changed=changed, given=given, show_values=True)
    assert {m.target_value for m in table.mismatches} == {"7"}
    _, table, _ = check(spark, changed=changed, given=given, show_keys=False)
    assert table.mismatches == []


def test_a_number_can_refer_to_a_text_and_to_some_rows_only(spark):
    _, table, _ = check(spark, given={"refers_to": {"customer_id": "r_customers.code"}})
    assert table.status is Status.PASS, table.checks
    some = {"table": "r_customers", "column": "id", "where": "id < 2"}
    _, _, found = check(spark, given={"refers_to": {"customer_id": some}})
    assert found.measures[1].target_value == "3" and "Give keys to see which rows" in found.message


def test_repeated_values_are_shown_with_their_rows(spark):
    _, table, _ = check(
        spark,
        "SELECT * FROM VALUES (1, 'a'), (1, 'a'), (1, 'b'), (NULL, 'c'), (NULL, 'c') t(x, y)",
        given={"unique": [["x"], ["x", "y"]]},
    )
    assert [(m.keys, m.reason) for m in table.mismatches] == [
        ({"x": "1"}, "x is unique: 3 rows"),
        ({"x": "1", "y": "a"}, "x, y are unique together: 2 rows"),
    ]


def test_a_milder_rule_only_warns_and_the_worst_comes_first(spark):
    changed = {"status": "'new'", "amount": "NULL"}
    given = {"not_null": "amount", "warn": dqparity.rules(allowed={"status": ["paid"]}), "keys": "sale_id"}
    _, table, found = check(spark, changed=changed, given=given)
    assert table.status is Status.FAIL and found.message.index("amount") < found.message.index("status")
    given = {"warn": {"allowed": {"status": ["paid"]}}}
    run, table, _ = check(spark, changed=changed, given=given)
    assert (table.status, run.passed) == (Status.WARN, True)


def test_a_condition_that_is_null_is_counted_but_not_broken(spark):
    changed = {"shipped_on": "CASE WHEN sale_id = 1 THEN NULL ELSE shipped_on END"}
    _, table, found = check(spark, changed=changed)
    assert table.status is Status.PASS
    said = next(m.message for m in found.measures if m.metric == "conditions")
    assert said == "ships after the order (it gives NULL for 1 row, which doesn't break it)"


def test_one_wrong_rule_does_not_spoil_the_others(spark):
    given = {
        "not_null": ["sale_id", "amont"],
        "allowed": {"status": [1]},
        "between": {"status": [0, 1]},
        "conditions": {"no such function": "nonsense(sale_id) > 1", "right": "sale_id >= 0"},
        "refers_to": {"customer_id": "r_nowhere.id"},
        "fresh": {"sale_id": "1d"},
    }
    _, table, found = check(spark, given=given)
    said = {m.message.split(" (")[0]: (m.status.value, m.message) for m in found.measures[1:]}
    assert table.status is Status.ERROR
    assert [name for name, (status, _) in said.items() if status == "pass"] == ["sale_id always has a value", "right"]
    text = "\n".join(message for _, message in said.values())
    for words in (
        "amont isn't a column of the table. Did you mean amount?",
        "status holds text, and 1 isn't a text. Put quotes around it",
        "fresh needs a column with dates",
        "nonsense",
        "The table wasn't found",
    ):
        assert words in text


def test_an_empty_table_is_a_warning_and_a_future_date_is_not_new(spark):
    _, table, found = check(spark, f"SELECT * FROM ({SALES}) WHERE sale_id < 0", given={"not_null": "sale_id"})
    assert (table.status, found.message) == (Status.WARN, "The table is empty, so its rules had no rows to look at")
    _, table, found = check(
        spark, changed={"loaded_at": "TIMESTAMP'9999-12-31 00:00:00'"}, given={"fresh": {"loaded_at": "1d"}}
    )
    assert table.status is Status.FAIL and "it has no date up to now" in found.message
    _, _, found = check(spark, changed={"loaded_at": "current_date() - 4"}, given={"fresh": {"loaded_at": "2d"}})
    assert "the newest is 4 days old" in found.message


def test_rules_stand_beside_a_load_and_a_transformation_in_one_report(spark, tmp_path):
    spark.sql(SALES).createOrReplaceTempView("r_raw")
    spark.sql("SELECT sale_id, status FROM r_raw").createOrReplaceTempView("r_clean")
    spark.sql("SELECT 1 AS id, CAST(NULL AS STRING) AS name").createOrReplaceTempView("r_alone")
    steps = dqparity.transformations()
    steps["r_clean"] = dqparity.expect("r_raw", keys="sale_id", rules=dqparity.rules(allowed={"status": ["paid"]}))
    steps["r_alone"] = dqparity.rules(not_null="name", keys="id")
    path = tmp_path / "r.html"
    run = dqparity.run(steps, spark=spark, verbose=False, raise_on_fail=False, results=False, report=path)
    both, alone = run.tables
    assert [c.check for c in both.checks] == ["schema", "row_count", "duplicates", "totals", "rows", "rules"]
    assert [c.status.value for c in both.checks] == ["pass"] * 5 + ["fail"]
    assert (both.rechecked, alone.status, alone.inputs) == (False, Status.FAIL, ())
    page = path.read_text(encoding="utf-8")
    for words in ("Rows that break it", "status is paid", "Rules that hold", "Breaks a rule", "0 of 2 tables passed"):
        assert words in page
    text = dqparity.report.to_text(run)
    assert "rules on r_alone" in text and "rows that break a rule:" in text


def test_true_and_false_can_be_allowed(spark):
    spark.sql(
        "SELECT * FROM VALUES (1, true), (2, true), (3, false), (4, NULL) AS t(id, paid)"
    ).createOrReplaceTempView("r_flags")
    for allowed, broken in (([True], "1"), ([1], "1"), ([True, False], "0"), ([0], "2")):
        steps = dqparity.transformations({"r_flags": dqparity.rules(allowed={"paid": allowed})})
        run = dqparity.run(steps, spark=spark, verbose=False, raise_on_fail=False, results=False)
        assert run.tables[0].checks[0].measures[1].target_value == broken, run.tables[0].checks
