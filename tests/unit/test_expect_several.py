"""The words for unions, joins and summed tables: what is read, what is refused, and how tables of a run are linked."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

import dqparity
from dqparity import config, page, report, runner
from dqparity.checks import check_schema
from dqparity.errors import ConfigError
from dqparity.model import CheckResult, CheckSpec, Measure, RunResult, Settings, Status, TableResult

NOW = datetime(2026, 12, 27, tzinfo=UTC)


def loaded(**expected):
    steps = dqparity.transformations({"silver.t": dqparity.expect(**expected)})
    return config.load_checks(steps.documents(), Settings({}))[0]


def test_a_union_by_names_or_by_tables():
    spec = loaded(union=["bronze.a", "bronze.b"])
    assert [(part.name, part.relation.table) for part in spec.expect.union] == [
        ("bronze.a", ("bronze", "a")),
        ("bronze.b", ("bronze", "b")),
    ]
    spec = loaded(union={"erp": "bronze.a", "crm": {"query": "SELECT 1 AS id", "columns": {"id": "nr"}, "where": "x"}})
    assert spec.expect.union[1].columns == {"id": "nr"} and spec.expect.union[1].where == (("x", "x"),)
    assert spec.source.relation.table == ("bronze", "a")


def test_a_join_on_a_column_on_several_and_on_a_condition():
    def on(value):
        return loaded(source="b.o", join={"c": {"table": "s.c", "on": value}}).expect.joins[0].on

    assert on("id") == "`id` = c.`id`"
    assert on(["id", "my day"]) == "`id` = c.`id` AND `my day` = c.`my day`"
    assert on("id = c.nr AND c.active") == "id = c.nr AND c.active"


def test_the_groups_are_the_keys_and_totals_are_shown():
    spec = loaded(source="silver.o", group_by=["month", "shop"], totals={"revenue": "sum(amount)"}, tolerance="1%")
    assert spec.keys == ("month", "shop") and spec.show_values
    assert spec.expect.group_by == {"month": "`month`", "shop": "`shop`"} and str(spec.expect.tolerance) == "1%"
    assert not loaded(source="silver.o", group_by="month", totals={"n": "count(*)"}, show_values=False).show_values
    assert not loaded(source="silver.o").show_values


@pytest.mark.parametrize(
    ("expected", "problem"),
    [
        ({"union": ["bronze.a"]}, "at least two sources"),
        ({"union": ["bronze.a", "bronze.b"], "source": "bronze.c"}, "isn't used with expect.union"),
        ({"union": {"a": {"columns": {}}, "b": "bronze.b"}}, "needs a table or a query"),
        ({"union": {"a": {"tabel": "x"}, "b": "bronze.b"}}, "Did you mean table"),
        ({"source": "b.o", "join": {"c": {"table": "s.c"}}}, "on is missing"),
        ({"source": "b.o", "join": {"c": {"on": "id"}}}, "needs a table or a query"),
        ({"source": "b.o", "join": {"c": {"table": "s.c", "on": "id", "how": "full"}}}, "must be one of left, inner"),
        ({"source": "b.o", "join": {"a b": {"table": "s.c", "on": "id"}}}, "must be a short name"),
        ({"source": "b.o", "join": {"c": {"table": "s.c", "on": "id = c.id AND rand() > 0"}}}, "gives another value"),
        ({"source": "b.o", "group_by": "month"}, "totals is missing"),
        ({"source": "b.o", "totals": {"n": "count(*)"}}, "group_by is missing"),
        ({"source": "b.o", "totals": {"n": "count(*)"}, "group_by": "m", "columns": {"x": "y"}}, "beside totals"),
        ({"source": "b.o", "totals": {"M": "count(*)"}, "group_by": "m"}, "has a name that group_by has too"),
        ({"source": "b.o", "totals": {"n": "count(*)"}, "group_by": "m", "keys": "n"}, "isn't in expect.group_by"),
        ({"source": "b.o", "tolerance": "much"}, "tolerance"),
    ],
)
def test_what_is_refused(expected, problem):
    with pytest.raises(ConfigError, match=problem):
        loaded(**expected)


def test_a_table_made_from_itself_is_refused():
    for expected in (
        {"union": ["bronze.a", "silver.t"]},
        {"source": "b.o", "join": {"c": {"table": "silver.t", "on": "id"}}},
    ):
        with pytest.raises(ConfigError, match="compared with itself"):
            runner._refuse_self_comparison([loaded(**expected)])


def test_saved_and_read_back_and_listed(tmp_path):
    steps = dqparity.transformations(
        {
            "silver.c": dqparity.expect(union=("bronze.a", "bronze.b"), keys="id"),
            "gold.m": dqparity.expect(
                "silver.o",
                join={"c": {"table": "silver.c", "on": ("id",)}},
                group_by={"m": "month(d)"},
                totals={"n": "count(*)"},
            ),
        }
    )
    assert repr(steps) == "bronze.a + bronze.b -> silver.c\nsilver.o, joined with silver.c -> gold.m"
    steps.save(tmp_path / "steps.yml")
    assert config.load_checks(tmp_path / "steps.yml", Settings({})) == config.load_checks(
        steps.documents(), Settings({})
    )


def test_a_bare_on_in_a_file(tmp_path):
    path = tmp_path / "t.yml"
    path.write_text(
        "source: {table: b.o}\ntarget: {table: s.o}\nexpect:\n  join:\n    c:\n      table: s.c\n      on: id\n",
        encoding="utf-8",
    )
    assert config.load_checks(path, Settings({}))[0].expect.joins[0].on == "`id` = c.`id`"


def result(name, status=Status.PASS, **more):
    return TableResult(name, "x", name, status, [], [], [], started_at=NOW, finished_at=NOW, **more)


def test_the_tables_of_a_run_are_linked():
    documents = [
        {"name": "orders", "source": {"table": "erp.orders"}, "target": {"table": "lake.bronze.orders"}},
        *dqparity.transformations(
            {
                "silver.orders": dqparity.expect("bronze.orders"),
                "silver.lines": dqparity.expect(query="SELECT * FROM `bronze`.`lines` JOIN bronze.orders_old"),
                "gold.sales": dqparity.expect(
                    "silver.orders", join={"l": {"table": "silver.lines", "on": "id"}}, keys="id"
                ),
            }
        ).documents(),
    ]
    specs = config.load_checks(documents, Settings({}))
    tables = [
        result("lake.bronze.orders", Status.FAIL),
        result("silver.orders", Status.FAIL),
        result("silver.lines"),
        result("gold.sales"),
    ]
    runner._link(specs, tables)
    assert [table.step for table in tables] == [1, 2, 2, 3]
    assert [table.broken_inputs for table in tables] == [
        (),
        ("lake.bronze.orders",),
        (),
        ("lake.bronze.orders",),  # the first wrong one, not the one between
    ]
    assert tables[3].inputs == ("silver.orders", "silver.lines")


def test_steps_are_named_and_a_run_of_one_step_has_none():
    run = RunResult("r", NOW, NOW, [result("bronze.a")], "fabric", None, None, None, "0.6.0")
    assert report.steps(run) == {}
    run.tables.append(result("erp: silver.b", transformed=True, step=2))
    assert report.steps(run) == {1: "Step 1: loaded from the source (bronze)", 2: "Step 2: transformed (silver)"}
    assert "<h1>Load and transformations in Fabric</h1>" in page.to_page(run)


def test_where_the_rows_of_a_summed_table_went():
    measure = Measure("rows", Status.FAIL, source_value="12", target_value="11", difference="-1")
    table = result(
        "gold.m",
        Status.FAIL,
        transformed=True,
        summed=True,
        rows_in=100,
        parts=(("erp", 60), ("crm", 40)),
        added=(("the join with silver.c", 5),),
        removed=(('the filter "x"', 15),),
        unmatched=(("silver.c", 3),),
    )
    table.checks.append(CheckResult("row_count", Status.FAIL, "", [measure]))
    went = page._where_rows_went(table)
    for text in (
        "Rows from erp</td><td class=number>60",
        "Rows in the input</td><td class=number>100",
        "finds several rows for one</td><td class=number>+5",
        "Rows kept</td><td class=number>90",
        "Summed into groups</td><td class=number>12",
        "without a match in silver.c</td><td class=number>3",
        "Difference</td><td class=number>-1",
    ):
        assert text in went, text


def test_a_wider_type_of_a_calculated_column_is_no_problem():
    from dqparity.compare import pair_columns
    from dqparity.dialects.spark import SparkSql
    from dqparity.model import Column

    def pairing(source, target):
        parse = SparkSql().parse_type
        return pair_columns(
            [Column("a", parse(source), True)], [Column("a", parse(target), True)], {}, frozenset(), "UTC"
        )

    check = CheckSpec("schema")
    assert check_schema(check, pairing("decimal(28,2)", "decimal(12,2)")).status is Status.FAIL
    assert check_schema(check, pairing("decimal(28,2)", "decimal(12,2)"), {"a"}).status is Status.PASS
    assert check_schema(check, pairing("decimal(28,2)", "decimal(12,1)"), {"a"}).status is Status.FAIL
    assert check_schema(check, pairing("bigint", "int"), {"a"}).status is Status.PASS
