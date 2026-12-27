import tempfile
from pathlib import Path
from typing import ClassVar

import pytest
import yaml

from dqparity import drafting, mapping
from dqparity.errors import ConfigError, DQParityError
from dqparity.model import Column, ColumnType, ConnectionSpec, Family, NotChecked, Settings


def column(name, family=Family.NUMBER):
    return Column(name, ColumnType(family, "x"))


class Client:
    def close(self):
        pass


class Source:
    """A database side with its schemas, tables and keys."""

    data: ClassVar[dict] = {}
    keys: ClassVar[dict] = {}
    asked: ClassVar[list] = []

    @classmethod
    def schemas(cls, client):
        return sorted(cls.data)

    @classmethod
    def tables(cls, client, schema):
        cls.asked.append(schema)
        return cls.data.get(mapping.config.split_name(schema)[-1], {})

    @classmethod
    def primary_keys(cls, client, schema):
        return cls.keys.get(mapping.config.split_name(schema)[-1], {})


@pytest.fixture
def world(monkeypatch):
    class World:
        lakehouse: ClassVar[dict] = {"silver": ["customers", "orders", "calendar"]}
        kind = "mysql"
        driver = "auto"

    world = World()
    Source.data = {"shop": {name: [column("id")] for name in ("customers", "orders", "audit_log")}}
    Source.keys = {"shop": {"customers": ["id"], "orders": ["id", "line"]}}
    Source.asked = []

    def sign_in(spec, spark=None):
        return ConnectionSpec(
            spec.name,
            database="shop",
            type=world.kind,
            driver=world.driver,
            fabric_type="Oracle",
            fabric_connection=spec.fabric_connection,
        )

    monkeypatch.setattr(mapping, "sign_in", sign_in)
    monkeypatch.setattr(mapping, "open_client", lambda spec, spark=None: Client())
    monkeypatch.setattr(mapping, "side_class", lambda spec: Source)
    monkeypatch.setattr(mapping, "spark_tables", lambda spark, schema: world.lakehouse[schema])
    monkeypatch.setattr(mapping.platforms, "get_spark", lambda spark=None: spark or object())
    return world


def states(tables):
    return {entry.name: entry.state for entry in tables._entries}


def test_map_matches_suggests_and_leaves_the_rest(world):
    world.lakehouse = {"silver": ["CUSTOMERS", "dim_order", "calendar"]}

    tables = mapping.map_tables("Shop MySQL", "silver")

    assert states(tables) == {"audit_log": "unmatched", "customers": "matched", "orders": "suggested"}
    assert tables["customers"] == {
        "name": "customers",
        "source": {"connection": "Shop MySQL", "table": "customers"},
        "target": {"table": "silver.CUSTOMERS"},
        "keys": ["id"],
    }
    assert "target" not in tables["orders"] and tables["orders"]["keys"] == ["id", "line"]
    text = str(tables)
    assert text.index("audit_log") < text.index("orders") < text.index("customers")
    assert "silver.dim_order" in text and "silver.calendar" in text and "tables.accept()" in text
    assert "<table" in tables._repr_html_()


@pytest.mark.parametrize(
    ("source", "target"),
    [
        ("customer", "dim_customers"),
        ("categories", "Category"),
        ("order_items", "stg_OrderItem"),
        ("addresses", "address_raw"),
        ("shop_sales", "sales"),
    ],
)
def test_suggestions(world, source, target):
    layers = mapping._LAYERS | {"shop"}
    assert mapping._forms(source, layers) & mapping._forms(target, layers)


def test_no_suggestion_when_two_could_be_meant(world):
    world.lakehouse = {"silver": ["dim_customer", "stg_customers", "order"]}
    Source.data = {"shop": {"customer": [column("id")], "orders": [], "Orders_": []}}

    tables = mapping.map_tables("c", "silver")

    assert states(tables) == {"customer": "unmatched", "orders": "unmatched", "Orders_": "unmatched"}


def test_same_name_in_two_target_schemas(world):
    world.lakehouse = {"silver": ["customers"], "gold": ["Customers"]}

    tables = mapping.map_tables("c", ["silver", "gold"])

    assert states(tables)["customers"] == "unmatched"
    assert "found in silver and gold" in str(tables)


def test_two_source_schemas_with_one_table_name(world):
    world.kind = "postgres"
    world.lakehouse = {"silver": ["orders", "hr_orders", "sales_orders"]}
    Source.data = {"hr": {"orders": []}, "sales": {"orders": []}}

    both = mapping.map_tables("c", "silver", source_schema=["hr", "sales"])
    assert list(both) == ["hr.orders", "sales.orders"]
    assert set(states(both).values()) == {"unmatched"} and "would all be silver.orders" in str(both)
    with pytest.raises(ConfigError, match=r"orders could mean hr\.orders, sales\.orders"):
        both["orders"]

    named = mapping.map_tables("c", "silver", source_schema=["hr", "sales"], target_name="{schema}_{table}")
    assert named["sales.orders"]["source"]["table"] == "sales.orders"
    assert named["hr.orders"]["target"]["table"] == "silver.hr_orders"


def test_names_that_differ_only_in_case(world):
    world.lakehouse = {"silver": ["orders"]}
    Source.data = {"shop": {"Orders": [], "orders": []}}

    tables = mapping.map_tables("c", "silver")

    assert states(tables) == {"Orders": "unmatched", "orders_2": "matched"}
    assert tables["Orders"]["source"]["table"] == "Orders"
    assert tables["orders"]["source"]["table"] == "orders"


def test_a_name_that_needs_quoting_keeps_its_key(world):
    world.kind = "sqlserver"
    Source.data = {"sales data": {"order.lines": [column("Line No")]}}
    Source.keys = {"sales data": {"order.lines": ["Line No"]}}
    world.lakehouse = {"silver": ["order.lines"]}

    tables = mapping.map_tables("c", "silver")

    entry = tables["order.lines"]
    assert entry["source"]["table"] == "[sales data].[order.lines]" and entry["keys"] == ["Line No"]
    assert entry["target"]["table"] == "silver.`order.lines`"
    assert mapping.config.split_name(Source.asked[0]) == ("sales data",)


def test_several_schemas_ask_which(world):
    world.kind = "postgres"
    Source.data = {"hr": {}, "sales": {}}

    with pytest.raises(ConfigError, match=r"c has these schemas: hr, sales\. Say which with source_schema="):
        mapping.map_tables("c", "silver")


def test_include_and_exclude(world):
    tables = mapping.map_tables("c", "silver", include="*s", exclude="ord*")

    assert list(tables) == ["customers"]


def test_changes(world):
    world.lakehouse = {"silver": ["dim_order", "customers", "people"], "gold": ["dim_customer"]}
    tables = mapping.map_tables("c", ["silver", "gold"])

    tables["CUSTOMERS"] = "gold.dim_customer"
    assert tables["customers"]["target"] == {"table": "gold.dim_customer"} and states(tables)["customers"] == "set"
    tables["audit_log"] = "bronze.anything"  # a schema that wasn't listed is taken as given
    with pytest.raises(ConfigError, match=r"no table silver\.peopel.*Did you mean people"):
        tables["audit_log"] = "silver.peopel"
    with pytest.raises(ConfigError, match=r"Did you mean customers"):
        tables["customer"] = None
    with pytest.raises(ConfigError, match="isn't a setting"):
        tables["customers"] = {"keyz": ["id"]}
    assert "keyz" not in tables["customers"]

    held = tables["customers"]
    tables["customers"] = {"columns": {"ignore": ["x"]}, "source": {"filter": "id > 1"}}
    assert held["columns"] == {"ignore": ["x"]} and held["source"]["table"] == "customers"
    assert held["source"]["filter"] == "id > 1"

    tables.accept("orders")
    assert tables["orders"]["target"]["table"] == "silver.dim_order"
    with pytest.raises(ConfigError, match="no suggestion"):
        tables["new"] = {"source": {"query": "SELECT 1 AS id"}, "target": {"table": "silver.people"}}
        tables["new"] = None
        tables.accept("new")
    tables["new"] = {"keys": ["id"]}
    assert states(tables)["new"] == "set" and len(tables) == 4 and "new" in tables


def test_a_new_table_needs_a_target(world):
    tables = mapping.map_tables("c", "silver")

    with pytest.raises(ConfigError, match="target is missing"):
        tables["extra"] = {"keys": ["id"]}
    assert "extra" not in tables


def test_a_dict_changed_in_place_is_checked_before_use(world, tmp_path):
    tables = mapping.map_tables("c", "silver")
    tables["orders"]["colums"] = {}

    with pytest.raises(ConfigError, match="colums isn't a setting"):
        tables.save(tmp_path / "map.yml")
    with pytest.raises(ConfigError, match="colums isn't a setting"):
        tables.for_run(None, None)


def test_save_and_load(world, tmp_path):
    world.lakehouse = {"silver": ["dim_order", "customers", "calendar"]}
    Source.data["shop"]["${odd}"] = []
    tables = mapping.map_tables("Shop MySQL", "silver")
    tables["${odd}"] = None
    path = tmp_path / "new folder" / "map.yml"

    tables.save(path)

    text = path.read_text(encoding="utf-8")
    assert text.startswith("# dqparity table map: Shop MySQL -> silver\n")
    data = yaml.safe_load(text)
    assert data["settings"] == {"connections": {"Shop MySQL": {"fabric_connection": "Shop MySQL"}}}
    assert [item["name"] for item in data["tables"]] == ["customers"]
    assert data["source_connection"] == "Shop MySQL" and "target_connection" not in data
    assert [(item.get("source"), item.get("reason"), item.get("suggestion")) for item in data["not_checked"]] == [
        ("`$${odd}`", "left out", None),
        ("audit_log", "no Fabric table", None),
        ("orders", "suggested", "silver.dim_order"),
        (None, None, None),
    ]
    assert data["not_checked"][2]["check"]["keys"] == ["id", "line"]
    assert data["not_checked"][3] == {"target": "silver.calendar"}

    loaded = mapping.load_map(path)
    assert states(loaded) == {
        "customers": "set",
        "audit_log": "unmatched",
        "orders": "suggested",
        "${odd}": "left out",
    }
    settings, specs, rest = loaded.for_run(None, None)
    assert [spec.name for spec in specs] == ["customers"] and settings.connections["Shop MySQL"]
    assert rest == [
        NotChecked("`$${odd}`", "source", "left out", True),
        NotChecked("audit_log", "source", "no Fabric table when the map was saved", False),
        NotChecked("orders", "source", "suggested silver.dim_order", False),
        NotChecked("silver.calendar", "target", "no source table uses it", True),
    ]
    loaded.accept()
    loaded["audit_log"] = "silver.calendar"
    assert [spec.source.relation.table for spec in loaded.for_run(None, None)[1]] == [
        ("customers",),
        ("audit_log",),
        ("orders",),
    ]
    assert [item.table for item in loaded.for_run(None, None)[2]] == ["`$${odd}`"]
    loaded.save(path)
    assert len(mapping.load_map(path).for_run(None, None)[1]) == 3


def test_a_password_is_never_saved(world):
    settings = {"connections": {"c": {"server": "s", "database": "d", "auth": {"user": "u", "password": "plain"}}}}

    with pytest.raises(ConfigError, match="password") as refused:
        mapping.map_tables("c", "silver", settings=settings)
    assert "plain\n" not in str(refused.value)


def test_a_settings_file_is_kept_as_written(world, tmp_path):
    path = tmp_path / "dqparity.yml"
    path.write_text("connections:\n  erp: {fabric_connection: '${name}'}\n", encoding="utf-8")
    tables = mapping.map_tables("erp", "silver", settings=path, variables={"name": "Real"})
    tables.save(tmp_path / "map.yml")

    saved = yaml.safe_load((tmp_path / "map.yml").read_text(encoding="utf-8"))
    assert saved["settings"] == {"connections": {"erp": {"fabric_connection": "${name}"}}}
    assert mapping.load_map(tmp_path / "map.yml", variables={"name": "x"}).for_run(None, None)[0].connections["erp"]


@pytest.mark.parametrize(
    ("arguments", "message"),
    [
        ({"settings": Settings({})}, "as a dict or a settings file"),
        ({"target": None}, "Give target"),
        ({"source": None}, "Give source, a connection, or source_schema"),
        ({"pipeline": "p"}, "Leave out source, target"),
        ({"workspace": "w"}, "only goes with pipeline"),
        ({"target_connection": "nope"}, "no connection called nope"),
    ],
)
def test_wrong_arguments(world, arguments, message):
    with pytest.raises(ConfigError, match=message):
        mapping.map_tables(**{"source": "c", "target": "silver", **arguments})


def test_no_spark(monkeypatch):
    monkeypatch.setattr(mapping.platforms, "get_spark", lambda spark=None: None)

    with pytest.raises(DQParityError, match="Run it in a notebook"):
        mapping.map_tables("c", "silver")


def test_a_lakehouse_schema_as_source(world):
    world.lakehouse = {"bronze": ["customers", "dqparity_runs"], "silver": ["customers"]}

    tables = mapping.map_tables(None, "silver", source_schema="bronze")

    assert list(tables) == ["customers"]
    assert tables["customers"]["source"] == {"table": "bronze.customers"}


def test_a_warehouse_as_target(world):
    world.kind = "sqlserver"
    Source.data = {"dbo": {"orders": []}}
    settings = {"connections": {"wh": {"server": "w", "database": "w"}, "c": {"server": "s", "database": "d"}}}

    tables = mapping.map_tables("c", "dbo", target_connection="wh", settings=settings)

    assert tables["orders"]["target"] == {"connection": "wh", "table": "dbo.orders"}
    tables["orders"] = "dbo.orders"
    assert tables["orders"]["target"] == {"connection": "wh", "table": "dbo.orders"}


def test_a_copied_source_is_listed_from_its_catalog(world, monkeypatch):
    world.kind, world.driver = None, "copy"
    monkeypatch.setattr(mapping.catalogs, "schemas", lambda spec, spark: ["SHOP"])
    monkeypatch.setattr(mapping.catalogs, "tables", lambda spec, schema, spark: {"ORDERS": ["ID"], "a b": []})
    world.lakehouse = {"silver": ["orders"]}

    tables = mapping.map_tables("c", "silver")

    assert tables["orders"]["source"]["table"] == "SHOP.ORDERS" and tables["orders"]["keys"] == ["ID"]
    assert tables["a b"]["source"] == {"connection": "c", "query": 'SELECT * FROM "SHOP"."a b"'}


def test_pairs_from_a_pipeline(world, monkeypatch):
    seen = {}

    def draft(pipeline, folder, settings, **options):
        seen.update(pipeline=pipeline, settings=settings, folder=folder, **options)
        path = Path(folder) / "orders.yml"
        path.write_text(
            "name: orders\nsource: {connection: Shop, table: shop.orders}\ntarget: {table: silver.orders}\n",
            encoding="utf-8",
        )
        report = drafting.DraftReport(written=[path], skipped=["files: it copies from files"], notes=["a note"])
        report.settings_lines = '  Shop:\n    fabric_connection: "id"'
        return report

    monkeypatch.setattr(mapping, "draft_from_pipeline", draft)

    tables = mapping.map_tables(pipeline="Load", workspace="w")

    assert seen["settings"] == {} and seen["workspace"] == "w"
    assert not Path(seen["folder"]).exists() and seen["folder"].startswith(tempfile.gettempdir())
    assert states(tables) == {"orders": "matched", "files": "unmatched"}
    assert "it copies from files" in str(tables) and "a note" in str(tables)
    settings, specs, rest = tables.for_run(None, None)
    assert settings.connections["Shop"].fabric_connection == "id" and len(specs) == 1
    assert rest == [NotChecked("files", "source", "it copies from files", False)]


def test_as_map_leaves_check_files_alone(tmp_path):
    check = tmp_path / "orders.yml"
    check.write_text("source: {table: a}\ntarget: {table: b}\n", encoding="utf-8")

    assert mapping.as_map(check) is None and mapping.as_map(tmp_path) is None and mapping.as_map({"tables": []}) is None
    with pytest.raises(ConfigError, match="isn't a table map"):
        mapping.load_map(check)


def test_a_map_with_nothing_to_check(tmp_path):
    path = tmp_path / "map.yml"
    path.write_text("tables: []\nnot_checked:\n  - {source: a, reason: left out}\n", encoding="utf-8")

    with pytest.raises(ConfigError, match="no table to check"):
        mapping.load_map(path).for_run(None, None)
    path.write_text("tables: []\nnot_checked:\n  - {reason: left out}\n", encoding="utf-8")
    with pytest.raises(ConfigError, match="a table map holds"):
        mapping.load_map(path)


@pytest.mark.parametrize(
    ("kind", "schema", "table", "expected"),
    [
        ("Oracle", "SHOP", "ORDERS", {"table": "SHOP.ORDERS"}),
        ("Oracle", "SHOP", "Orders", {"query": 'SELECT * FROM "SHOP"."Orders"'}),
        ("Snowflake", "shop", "ORDERS", {"query": 'SELECT * FROM "shop"."ORDERS"'}),
        ("AmazonRedshift", "shop", "orders", {"table": "shop.orders"}),
        ("AmazonRedshift", "shop", "Orders", {"query": 'SELECT * FROM "shop"."Orders"'}),
        ("Teradata", "Shop", "Orders", {"table": "Shop.Orders"}),
    ],
)
def test_quoted_names_of_copied_databases(kind, schema, table, expected):
    spec = ConnectionSpec("c", type=None, driver="copy", fabric_type=kind)

    assert mapping._source_side(spec, schema, table) == expected


def test_keys_survive_saving_a_table_without_a_target(world, tmp_path):
    world.lakehouse = {"silver": ["customers"]}
    tables = mapping.map_tables("c", "silver")
    tables.save(tmp_path / "map.yml")

    loaded = mapping.load_map(tmp_path / "map.yml")
    loaded["orders"] = "silver.orders"

    assert loaded["orders"]["keys"] == ["id", "line"] and loaded["orders"]["source"]["connection"] == "c"


def warehouse_map(world):
    world.kind = "sqlserver"
    Source.data = {"shop": {"customers": [], "orders": []}, "gold": {"dim_customer": [], "dim_order": []}}
    Source.keys = {}
    settings = {"connections": {"wh": {"fabric_connection": "wh"}}}
    return mapping.map_tables("Shop", "gold", source_schema="shop", target_connection="wh", settings=settings)


def sides(tables):
    return {spec.name: (spec.source.connection, spec.target.connection) for spec in tables.for_run(None, None)[1]}


def test_connections_survive_saving_and_accepting(world, tmp_path):
    tables = warehouse_map(world)
    tables.save(tmp_path / "wh.yml")

    loaded = mapping.load_map(tmp_path / "wh.yml")
    loaded.accept()

    assert sides(loaded) == {"customers": ("Shop", "wh"), "orders": ("Shop", "wh")}
    loaded = mapping.load_map(tmp_path / "wh.yml")
    loaded["customers"] = "gold.dim_customer"
    assert sides(loaded) == {"customers": ("Shop", "wh")}


def test_a_target_written_in_place_is_in_the_warehouse(world):
    tables = warehouse_map(world)

    tables["orders"]["target"] = {"table": "gold.dim_order"}

    assert sides(tables) == {"orders": ("Shop", "wh")}


def test_no_connection_is_taken_from_another_entry(tmp_path):
    path = tmp_path / "map.yml"
    path.write_text(
        "settings: {connections: {a: {fabric_connection: a}}}\n"
        "tables: [{name: t, source: {connection: a, table: s.t}, target: {table: x.t}}]\n"
        "not_checked: [{source: s.u, reason: no Fabric table}]\n",
        encoding="utf-8",
    )

    assert mapping.load_map(path)["u"]["source"] == {"table": "s.u"}


@pytest.mark.parametrize("name", ["sales (old)", "a\x85b", "a\u2028b", "a\u2029b"])
def test_odd_names_survive_saving(world, tmp_path, name):
    Source.data = {"shop": {name: [], "other": []}}
    world.lakehouse = {"silver": [f"dim_{name}", "other"]}
    tables = mapping.map_tables("c", "silver")
    tables.save(tmp_path / "map.yml")

    loaded = mapping.load_map(tmp_path / "map.yml")

    assert sorted(loaded) == sorted(tables) and loaded[name] == tables[name]
    assert {e.name: e.suggestion for e in loaded._entries} == {e.name: e.suggestion for e in tables._entries}


def test_wrong_keys_can_still_be_shown(world):
    tables = mapping.map_tables("c", "silver")
    tables["customers"]["keys"] = 5

    assert "5" in str(tables) and "<table" in tables._repr_html_()


@pytest.mark.parametrize("schema", ["MY.APP", 'MY"APP'])
def test_a_catalog_name_is_one_part(world, monkeypatch, tmp_path, schema):
    world.kind, world.driver = None, "copy"
    monkeypatch.setattr(mapping.catalogs, "schemas", lambda spec, spark: [schema])
    monkeypatch.setattr(mapping.catalogs, "tables", lambda spec, name, spark: {"ORDERS": []})
    world.lakehouse = {"silver": ["orders"]}

    tables = mapping.map_tables("c", "silver")

    written = tables["ORDERS"]["source"]["table"]
    assert mapping.config.split_name(written) == (schema, "ORDERS")
    tables["ORDERS"] = None
    tables.save(tmp_path / "map.yml")
    assert mapping.load_map(tmp_path / "map.yml")["ORDERS"]["source"]["table"] == written


@pytest.mark.parametrize("driver", ["auto", "copy"])
def test_a_schema_without_tables_is_refused(world, monkeypatch, driver):
    world.driver = driver
    monkeypatch.setattr(mapping.catalogs, "tables", lambda spec, name, spark: {})
    with pytest.raises(ConfigError, match="HRR holds no table"):
        mapping.map_tables("c", "silver", source_schema="HRR")


def test_an_empty_target_or_lakehouse_schema_is_refused(world):
    world.lakehouse = {"silver": [], "bronze": [], "gold": ["a"]}
    with pytest.raises(ConfigError, match=r"silver holds no table.*target"):
        mapping.map_tables("c", "silver")
    with pytest.raises(ConfigError, match=r"bronze holds no table.*source_schema"):
        mapping.map_tables(None, "gold", source_schema="bronze")


def test_bigquery_needs_the_dataset(world, monkeypatch):
    spec = ConnectionSpec("bq", driver="copy", fabric_type="GoogleBigQuery")
    with pytest.raises(ConfigError, match="US region only"):
        mapping._list_source(spec, None, None)


def test_a_skipped_copy_with_a_drafted_ones_name_is_listed(world, monkeypatch):
    def draft(name, folder, settings, **more):
        path = Path(folder) / "orders.yml"
        path.write_text("name: orders\nsource: {table: s.orders}\ntarget: {table: orders}\n", encoding="utf-8")
        skipped = ["orders: it is in another lakehouse.", f"dbo.events: {drafting.APPENDS}."]
        adding = {"name": "events", "source": {"copy": {"source": {"type": "X"}}}, "target": {"table": "events"}}
        return drafting.DraftReport(written=[path], skipped=skipped, appending=[adding])

    monkeypatch.setattr(mapping, "draft_from_pipeline", draft)

    tables = mapping.map_tables(pipeline="Load")

    assert states(tables) == {"orders": "matched", "events": "suggested", "orders_2": "unmatched"}
