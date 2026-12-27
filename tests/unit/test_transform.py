"""What `expect` and the `expect` settings accept, and how they say what is wrong."""

from __future__ import annotations

import pytest

import dqparity
from dqparity import config
from dqparity.errors import ConfigError
from dqparity.model import ConnectionSpec, ExpectSpec, Settings
from dqparity.transform import Accounting

SETTINGS = Settings(connections={"erp": ConnectionSpec("erp", "host", "database")})


def load(**changes):
    document = {"name": "c", "source": {"table": "bronze.c"}, "target": {"table": "silver.c"}, "keys": ["id"]}
    (spec,) = config.load_checks({**document, **changes}, SETTINGS)
    return spec


def test_expect_writes_a_check_that_loads():
    tables = dqparity.transformations()
    tables["silver.customers"] = dqparity.expect(
        "bronze.customers",
        where="is_test = false",
        keys="customer_id",
        keep_latest="updated_at",
        where_latest=["is_deleted = false"],
        columns={"full_name": "concat(first_name, ' ', last_name)"},
        ignore="loaded_at",
        show_values=True,
    )
    (spec,) = config.load_checks(tables.documents(), Settings(connections={}))
    assert (spec.name, spec.target.relation.table, spec.source.relation.table) == (
        "silver.customers",
        ("silver", "customers"),
        ("bronze", "customers"),
    )
    assert spec.keys == ("customer_id",) and spec.ignore == {"loaded_at"} and spec.show_values
    assert spec.expect == ExpectSpec(
        columns={"full_name": "concat(first_name, ' ', last_name)"},
        where=(("is_test = false", "is_test = false"),),
        keep_latest=("updated_at",),
        where_latest=(("is_deleted = false", "is_deleted = false"),),
    )


def test_a_table_can_be_a_plain_copy_or_a_query():
    tables = dqparity.transformations(
        {"silver.a": dqparity.expect("bronze.a"), "silver.b": dqparity.expect(query="SELECT 1 AS id")}
    )
    first, second = config.load_checks(tables.documents(), Settings(connections={}))
    assert first.expect == ExpectSpec() == second.expect
    assert second.source.relation.query == "SELECT 1 AS id"
    assert repr(tables) == "bronze.a -> silver.a\nquery -> silver.b"
    del tables["silver.a"]
    assert list(tables) == ["silver.b"] and len(tables) == 1


def test_a_table_needs_an_expectation():
    with pytest.raises(ConfigError, match=r"dqparity\.expect"):
        dqparity.transformations()["silver.a"] = "bronze.a"


@pytest.mark.parametrize(
    ("changes", "message"),
    [
        ({"expect": {"keep_latst": "x"}}, "Did you mean keep_latest"),
        ({"expect": {"keep_latest": ["updated_at desc"]}}, "has asc or desc"),
        ({"expect": {"keep_latest": ["updated_at"]}, "keys": []}, "keep_latest keeps one row for each of the keys"),
        ({"expect": {"where_latest": "x = 1"}}, "needs keep_latest"),
        ({"expect": {"where": "x = 1; DROP TABLE y"}}, "has a semicolon"),
        ({"expect": {"where": {"no tests": "d < current_date()"}}}, r"expect.where.no tests uses current_date"),
        ({"expect": {"columns": {"at": "current_timestamp"}}}, "uses current_timestamp"),
        ({"expect": {"columns": {"code": "UUID()"}}}, "gives another value on every run"),
        ({"expect": {"columns": {"a": "x", "A": "y"}}}, "lists the same column twice"),
        (
            {"expect": {}, "source": {"connection": "erp", "table": "dbo.c"}},
            "must be a table or query of the lakehouse",
        ),
        ({"expect": {}, "columns": {"rename": {"a": "b"}}}, "Write new_name: old_name"),
        ({"expect": {"distinct": "yes"}}, "must be true or false"),
    ],
)
def test_wrong_settings_are_named(changes, message):
    with pytest.raises(ConfigError, match=message):
        load(**changes)


@pytest.mark.parametrize("sql", ["concat('now()', a)", "`current_date`", "known(a)", "a -- rand()\n + 1"[:1], "brand"])
def test_harmless_expressions_are_accepted(sql):
    assert load(expect={"columns": {"b": sql}}).expect.columns == {"b": sql}


def test_expect_cannot_be_a_default():
    with pytest.raises(ConfigError, match="isn't a setting"):
        config.load_settings({"defaults": {"expect": {"distinct": True}}})


def test_the_accounting_adds_up():
    found = Accounting(100, (('the filter "a"', 10), ("nothing", 0), ("keeping only the newest row by b", 5)))
    assert found.kept == 85
    assert (
        found.text() == '100 in the input, 10 removed by the filter "a", 5 removed by keeping only the newest row by b'
    )


HISTORY = {"from": "valid_from", "to": "valid_to"}


def test_history_names_its_columns():
    spec = load(
        expect={"history": {**HISTORY, "current": "is_current", "step": "1ms", "end": "2999-12-31"}}
    ).expect.history
    assert (spec.start, spec.end, spec.current, spec.current_is_column) == (
        "valid_from",
        "valid_to",
        "is_current",
        True,
    )
    assert (spec.step_sql, spec.no_end.isoformat()[:10], spec.gaps) == ("'1' MILLISECOND", "2999-12-31", "fail")
    assert not load(expect={"history": {**HISTORY, "current": "flag = 'Y'"}}).expect.history.current_is_column


@pytest.mark.parametrize(
    ("changes", "said"),
    [
        ({"expect": {"history": {"from": "a"}}}, "expect.history.to is missing"),
        ({"expect": {"history": {**HISTORY, "step": "1 day"}}}, "expect.history.step must be a time such as 1d"),
        ({"expect": {"history": {**HISTORY, "end": 5}}}, "expect.history.end must be the date"),
        ({"expect": {"history": {**HISTORY, "gaps": "no"}}}, "expect.history.gaps must be one of fail, warn, ignore"),
        ({"expect": {"history": {**HISTORY, "currant": "a"}}}, "Did you mean current?"),
        ({"expect": {"history": HISTORY}, "keys": []}, "keys is missing. A history table has several versions"),
        (
            {"expect": {"history": HISTORY}, "target": {"connection": "erp", "table": "a"}},
            "history needs a table of the lakehouse or catalog",
        ),
        ({"expect": {"history": HISTORY, "group_by": ["id"], "totals": {"n": "count(*)"}}}, "isn't used with totals"),
    ],
)
def test_wrong_history_is_explained(changes, said):
    with pytest.raises(ConfigError) as error:
        load(**changes)
    assert said in str(error.value)
