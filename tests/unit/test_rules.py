"""What `rules` and the `rules` settings accept, and how they say what is wrong."""

from __future__ import annotations

from datetime import date, timedelta

import pytest

import dqparity
from dqparity import config
from dqparity.errors import ConfigError
from dqparity.model import ConnectionSpec, Settings, Status
from dqparity.runner import _with_rules

SETTINGS = Settings(connections={"wh": ConnectionSpec("wh", "host", "database")})


def load(given, **changes):
    document = {"name": "s", "target": {"table": "gold.sales"}, "rules": given, **changes}
    (spec,) = config.load_checks(document, SETTINGS)
    return spec


def named(given):
    return [rule.name for rule in load(given).rules]


def test_rules_writes_a_check_that_loads(tmp_path):
    steps = dqparity.transformations()
    steps["gold.sales"] = dqparity.rules(
        unique="sale_id",
        not_null=["customer_id", "amount"],
        allowed={"status": ["paid", "open"]},
        between={"amount": [0, 1000], "sold_on": [date(2026, 1, 1), None], "discount": [None, 0.5]},
        refers_to={"customer_id": "gold.dim_customer.customer_id"},
        conditions={"ships after the order": "shipped_on >= ordered_on"},
        fresh={"loaded_at": "1d"},
        warn=dqparity.rules(not_null="email"),
        keys="sale_id",
        show_values=True,
    )
    assert repr(steps) == "rules -> gold.sales"
    steps.save(tmp_path / "steps.yml")
    for source in (steps.documents(), str(tmp_path / "steps.yml")):
        (spec,) = config.load_checks(source, Settings(connections={}))
        assert (spec.compared, spec.checks, spec.keys, spec.show_values) == (False, (), ("sale_id",), True)
        assert [(rule.name, rule.severity.value) for rule in spec.rules] == [
            ("sale_id is unique", "fail"),
            ("customer_id always has a value", "fail"),
            ("amount always has a value", "fail"),
            ("status is one of paid, open", "fail"),
            ("amount is between 0 and 1000", "fail"),
            ("sold_on is at least 2026-01-01", "fail"),
            ("discount is at most 0.5", "fail"),
            ("customer_id is in gold.dim_customer.customer_id", "fail"),
            ("the newest loaded_at is at most 1 day old", "fail"),
            ("ships after the order", "fail"),
            ("email always has a value", "warn"),
        ]
        reference = next(rule for rule in spec.rules if rule.kind == "refers_to")
        assert (reference.other.table, reference.other_column) == (("gold", "dim_customer"), "customer_id")
        assert next(rule.age for rule in spec.rules if rule.kind == "fresh") == timedelta(days=1)


def test_unique_takes_a_column_columns_together_or_several_of_them():
    assert named({"unique": "a"}) == ["a is unique"]
    assert named({"unique": ["a", "b"]}) == ["a, b are unique together"]
    assert named({"unique": [["a"], ["b", "c"]]}) == ["a is unique", "b, c are unique together"]


def test_a_reference_can_look_at_some_rows_only():
    given = {"customer": {"table": "gold.dim", "column": "id", "where": {"current rows": "is_current"}}}
    (rule,) = load({"refers_to": given}).rules
    assert rule.name == "customer is in gold.dim.id, where current rows"
    assert rule.other.filter == "(is_current\n)"
    (rule,) = load({"refers_to": {"customer": {"table": "gold.dim"}}}).rules
    assert rule.other_column == "customer"


def test_conditions_may_use_the_current_time_and_the_engines_own_sql():
    assert named({"conditions": ["sold_on <= current_date()"]}) == ["sold_on <= current_date()"]
    spec = load({"conditions": "[a;b] > 1"}, target={"connection": "wh", "table": "gold.sales"})
    assert spec.rules[0].sql == "[a;b] > 1"


@pytest.mark.parametrize(
    ("given", "said"),
    [
        ({}, "rules is empty. The rules are unique"),
        ({"uniqe": "a"}, "Did you mean unique?"),
        ({"warn": {"warn": {}}}, "rules.warn.warn isn't a setting"),
        ({"unique": [1]}, "rules.unique[0] must be a non-empty text"),
        ({"unique": [["a"], [2]]}, "rules.unique[1][0] must be a non-empty text"),
        ({"not_null": ["a", "A"]}, "rules.not_null lists the same name twice"),
        ({"allowed": {"a": "paid"}}, "rules.allowed.a must be a list of the values it may have"),
        ({"allowed": {"a": [None]}}, "rules.allowed.a must be a list of the values it may have"),
        ({"allowed": ["a"]}, "rules.allowed must be a group of settings"),
        ({"between": {"a": [1]}}, "rules.between.a must be the lowest and highest value"),
        ({"between": {"a": [None, None]}}, "rules.between.a must be the lowest and highest value"),
        ({"between": {"a": [5, 1]}}, "rules.between.a has the higher value first"),
        ({"refers_to": {"a": "customer_id"}}, "must name the table and its column"),
        ({"refers_to": {"a": {"column": "b"}}}, "rules.refers_to.a.table is missing"),
        ({"refers_to": {"a": 5}}, "rules.refers_to.a must be a non-empty text"),
        ({"fresh": {"a": "yesterday"}}, "rules.fresh.a is wrong: 'yesterday' isn't a duration"),
        ({"conditions": "a > 1; drop table b"}, "rules.conditions has a semicolon"),
    ],
)
def test_wrong_rules_are_explained(given, said):
    with pytest.raises(ConfigError) as error:
        load(given)
    assert said in str(error.value)


def test_rules_can_stand_beside_a_comparison():
    steps = dqparity.transformations()
    steps["silver.a"] = dqparity.expect("bronze.a", keys="id", rules=dqparity.rules(not_null="id"))
    (spec,) = config.load_checks(steps.documents(), SETTINGS)
    assert spec.compared and spec.expect is not None and [rule.name for rule in spec.rules] == ["id always has a value"]
    # What only has rules is still not compared when metrics are chosen.
    alone = load({"not_null": "id"})
    assert [bool(found.checks) for found in config.choose_metrics([spec, alone], "full")] == [True, False]


def test_defaults_for_a_comparison_do_not_concern_a_table_with_rules_only():
    settings = Settings(
        connections={"erp": ConnectionSpec("erp", "host", "database")},
        defaults={"source": {"connection": "erp"}, "cutoff": {"column": "x", "lag": "1h"}, "checks": ["rows"]},
    )
    (spec,) = config.load_checks({"name": "s", "target": {"table": "s"}, "rules": {"not_null": "a"}}, settings)
    assert not spec.compared and spec.cutoff is None and spec.source == spec.target


def test_rules_join_the_check_of_the_same_table():
    (loaded,) = config.load_checks(
        {"name": "orders", "source": {"table": "a.orders"}, "target": {"table": "bronze.Orders"}}, SETTINGS
    )
    same = load({"not_null": "id"}, name="bronze.orders", target={"table": "bronze.orders"}, keys=["id"])
    other = load({"not_null": "id"}, name="gold.orders", target={"table": "gold.orders"})
    first, second = _with_rules([same, loaded, other])
    assert (first.name, first.compared, len(first.rules), first.keys) == ("orders", True, 1, ("id",))
    assert (second.name, second.compared) == ("gold.orders", False)


def test_a_step_without_a_source_or_rules_is_refused():
    with pytest.raises(ConfigError, match=r"dqparity\.rules"):
        dqparity.transformations({"gold.sales": {"keys": ["id"]}})


def test_severity_is_kept():
    assert [rule.severity for rule in load({"not_null": "a", "warn": {"not_null": "b"}}).rules] == [
        Status.FAIL,
        Status.WARN,
    ]
