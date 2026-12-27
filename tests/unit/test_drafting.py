"""Tests for drafting check files, with a fake source, target and Fabric."""

from __future__ import annotations

import copy
from dataclasses import replace
from datetime import timedelta

import pytest

import dqparity
from dqparity import config, drafting
from dqparity.connections.fabric import FabricConnection
from dqparity.errors import ConfigError, ConnectionFailed, DQParityError, LoginFailed
from dqparity.model import Column, ColumnType, ConnectionSpec, Family, Settings

draft = drafting.draft
draft_from_pipeline = drafting.draft_from_pipeline

SETTINGS = Settings(connections={"erp": ConnectionSpec("erp", "host", "db")})
STAMP = ColumnType(Family.TIMESTAMP, "datetime2(3)", scale=3)
NUMBER = ColumnType(Family.NUMBER, "int", whole_max=2**31 - 1)


class FakeClient:
    closed = False

    def close(self):
        self.closed = True


class Schema:
    def __init__(self):
        self.source = ["orders", "customers"]
        self.keys = {"orders": ["order_id"]}
        self.target = ["Orders", "customers"]
        self.columns = {}
        self.client = FakeClient()
        self.connections = 0
        self.driver = "odbc"

    def sign_in(self, connection, spark=None):
        return replace(connection, driver=self.driver)

    def open_client(self, connection, spark=None):
        self.connections += 1
        self.client = FakeClient()
        return self.client

    def side(self, connection):
        fake = self

        class Side:
            @classmethod
            def tables(cls, client, name):
                assert not client.closed
                return {table: fake.columns.get(table, []) for table in fake.source}

            @classmethod
            def primary_keys(cls, client, name):
                assert not client.closed
                return fake.keys

        return Side


@pytest.fixture
def schema(monkeypatch):
    fake = Schema()
    monkeypatch.setattr(drafting.platforms, "get_spark", lambda spark=None: "spark")
    monkeypatch.setattr(drafting, "sign_in", fake.sign_in)
    monkeypatch.setattr(drafting, "open_client", fake.open_client)
    monkeypatch.setattr(drafting, "side_class", fake.side)
    monkeypatch.setattr(drafting, "spark_tables", lambda spark, name: fake.target)
    return fake


def names(paths):
    return [path.name for path in paths]


def test_a_file_per_table_with_a_target(schema, tmp_path):
    schema.source = ["orders", "customers", "audit"]
    schema.columns["orders"] = [Column("order_id", NUMBER), Column("ModifiedDate", STAMP)]

    report = draft("erp", "sales", "bronze", tmp_path, SETTINGS)

    assert names(report.written) == ["customers.yml", "orders.yml"]
    assert report.without_target == ["audit"] and report.without_key == ["customers"]
    assert schema.client.closed
    assert (tmp_path / "orders.yml").read_text(encoding="utf-8") == (
        "name: orders\n"
        "source: {connection: erp, table: sales.orders}\n"
        "target: {table: bronze.Orders}\n"
        "keys: [order_id]\n"
        "# To leave out rows changed in the last 15 minutes, remove the # from the next three lines.\n"
        "# cutoff:\n"
        "#   column: ModifiedDate\n"
        "#   lag: 15m\n"
    )
    assert "cutoff" not in (tmp_path / "customers.yml").read_text(encoding="utf-8")


def test_the_suggested_cutoff_works_when_uncommented(schema, tmp_path):
    schema.columns["orders"] = [Column("updated_at", STAMP)]
    draft("erp", "sales", "bronze", tmp_path, SETTINGS)
    path = tmp_path / "orders.yml"
    path.write_text(path.read_text(encoding="utf-8").replace("# cutoff", "cutoff").replace("#   ", "  "), "utf-8")

    orders = config.load_checks(path, SETTINGS)[0]

    assert orders.cutoff is not None
    assert orders.cutoff.source_column == "updated_at" and orders.cutoff.lag == timedelta(minutes=15)


def test_no_suggestion_for_a_column_that_is_not_a_date(schema, tmp_path):
    schema.columns["customers"] = [Column("updated_at", NUMBER)]

    report = draft("erp", "sales", "bronze", tmp_path, SETTINGS)

    assert not any("cutoff" in path.read_text(encoding="utf-8") for path in report.written)


def test_one_connection_serves_the_whole_draft(schema, tmp_path):
    schema.source = schema.target = [f"t{number}" for number in range(20)]

    draft("erp", "sales", "bronze", tmp_path, SETTINGS)

    assert schema.connections == 1 and schema.client.closed


def test_the_connection_is_closed_when_listing_fails(schema, monkeypatch, tmp_path):
    class Broken:
        @classmethod
        def tables(cls, client, name):
            raise ConnectionFailed("No.")

    monkeypatch.setattr(drafting, "side_class", lambda connection: Broken)

    with pytest.raises(ConnectionFailed):
        draft("erp", "sales", "bronze", tmp_path / "checks", SETTINGS)

    assert schema.client.closed and not (tmp_path / "checks").exists()


def test_a_copied_source_cannot_list_its_tables(schema, tmp_path):
    schema.driver = "copy"

    with pytest.raises(ConfigError, match="draft_from_pipeline"):
        draft("erp", "sales", "bronze", tmp_path, SETTINGS)


@pytest.mark.parametrize(("kind", "written"), [("postgres", 'sales."order lines"'), ("mysql", "sales.`order lines`")])
def test_tables_are_quoted_as_their_database_does(schema, tmp_path, kind, written):
    schema.source = schema.target = ["order lines"]
    settings = Settings(connections={"erp": ConnectionSpec("erp", "host", "db", type=kind)})

    report = draft("erp", "sales", "bronze", tmp_path, settings)
    loaded = config.load_checks(report.written[0], settings)[0]

    assert written in report.written[0].read_text(encoding="utf-8")
    assert loaded.source.relation.table == ("sales", "order lines")


def test_awkward_names_survive_a_round_trip(schema, tmp_path):
    awkward = [
        "on",
        "Zoë straße",
        "dqparity",
        "order details",
        "a.b",
        "x]y",
        "q`r",
        "it's",
        "{curly}",
        "${var}",
        "#1",
        "a: b",
        "null",
        "123",
    ]
    schema.source = awkward
    schema.target = awkward
    schema.keys = {name: ["key, with: punctuation", name] for name in awkward}

    report = draft("erp", "[my db].[my schema]", "lake.`bronze.v2`", tmp_path, SETTINGS)
    tables = {table.name: table for table in config.load_checks(tmp_path, SETTINGS)}

    assert len(report.written) == len(awkward) and set(tables) == set(awkward)
    for name, table in tables.items():
        assert table.source.relation.table == ("my db", "my schema", name)
        assert table.target.relation.table == ("lake", "bronze.v2", name)
        assert table.keys == ("key, with: punctuation", name)


def test_include_and_exclude_ignore_case(schema, tmp_path):
    schema.source = schema.target = ["Orders", "OrderLines", "OrdersOld", "customers"]

    report = draft("erp", "sales", "bronze", tmp_path, SETTINGS, include="ORDER*", exclude=["*old"])

    assert names(report.written) == ["OrderLines.yml", "Orders.yml"]
    assert report.without_target == []


def test_target_name_template(schema, tmp_path):
    schema.target = ["sales_orders"]

    report = draft("erp", "sales", "bronze", tmp_path, SETTINGS, target_name="{schema}_{table}")

    assert names(report.written) == ["orders.yml"] and report.without_target == ["customers"]
    assert "table: bronze.sales_orders" in report.written[0].read_text(encoding="utf-8")


def test_existing_files_are_left_alone_unless_overwrite(schema, tmp_path):
    (tmp_path / "orders.yml").write_text("mine", encoding="utf-8")

    report = draft("erp", "sales", "bronze", tmp_path, SETTINGS)

    assert names(report.kept) == ["orders.yml"] and names(report.written) == ["customers.yml"]
    assert (tmp_path / "orders.yml").read_text(encoding="utf-8") == "mine"

    report = draft("erp", "sales", "bronze", tmp_path, SETTINGS, overwrite=True)

    assert len(report.written) == 2 and report.kept == []


def test_names_that_are_no_file_names_and_differ_only_in_case(schema, tmp_path):
    schema.source = schema.target = ["a/b", "Orders", "orders"]

    report = draft("erp", "sales", "bronze", tmp_path / "new" / "folder", SETTINGS)

    assert names(report.written) == ["a_b.yml", "Orders.yml", "orders_2.yml"]
    loaded = config.load_checks(tmp_path / "new" / "folder", SETTINGS)
    assert sorted(table.name for table in loaded) == ["Orders", "a/b", "orders_2"]


def test_settings_are_found_next_to_the_folder(schema, tmp_path):
    (tmp_path / "dqparity.yml").write_text("connections:\n  erp: {server: host, database: db}\n", encoding="utf-8")

    report = draft("erp", "sales", "bronze", tmp_path / "checks")

    assert len(report.written) == 2


def test_an_unknown_connection(schema, tmp_path):
    with pytest.raises(ConfigError, match=r"no connection called crm.*defines: erp"):
        draft("crm", "sales", "bronze", tmp_path, SETTINGS)


def test_spark_is_needed(schema, tmp_path, monkeypatch):
    monkeypatch.setattr(drafting.platforms, "get_spark", lambda spark=None: None)

    with pytest.raises(DQParityError, match="Spark"):
        draft("erp", "sales", "bronze", tmp_path, SETTINGS)


def test_report_text(schema, tmp_path):
    schema.source = ["orders", "<audit>"]

    report = draft("erp", "sales", "bronze", tmp_path, SETTINGS)

    assert str(report).splitlines() == [
        "1 check file written: orders.yml",
        "1 source table without a target: <audit>",
    ]
    assert "&lt;audit&gt;" in report._repr_html_() and "<audit>" not in report._repr_html_()


# Drafting from a pipeline. The inputs are shaped like real activity runs.

LAKE = "11111111-1111-1111-1111-111111111111"
OTHER_LAKE = "22222222-2222-2222-2222-222222222222"
SHOP = "aaaaaaaa-0000-0000-0000-000000000001"
CRM = "aaaaaaaa-0000-0000-0000-000000000002"
PIPELINE = "bbbbbbbb-0000-0000-0000-000000000001"


def lakehouse(identifier=LAKE, name="lake"):
    properties = {"type": "Lakehouse", "typeProperties": {"artifactId": identifier, "rootFolder": "Tables"}}
    return {"name": name, "properties": properties}


def copy_run(
    target="orders",
    source_table="orders",
    query=None,
    *,
    connection=SHOP,
    schema="bronze",
    mode="OverwriteSchema",
    kind="AzureSqlSource",
    database="shop",
    translator=None,
    minute=0,
    status="Succeeded",
    rows=(10, 10),
    name="Copy one",
    lake=LAKE,
    sink_extra=None,
):
    properties = {"database": database} if database else {}
    if source_table:
        properties |= {"schema": "dbo", "table": source_table}
    source = {
        "type": kind,
        "partitionOption": "None",
        "datasetSettings": {"type": "AzureSqlTable", "typeProperties": properties, "schema": []},
    }
    if connection:
        source["datasetSettings"]["externalReferences"] = {"connection": connection}
    if query:
        source["oracleReaderQuery" if kind == "OracleSource" else "sqlReaderQuery"] = query
    written_to = {"table": target} | ({"schema": schema} if schema else {})
    sink = {
        "type": "LakehouseTableSink",
        "tableActionOption": mode,
        "datasetSettings": {"type": "LakehouseTable", "typeProperties": written_to, "linkedService": lakehouse(lake)},
    } | (sink_extra or {})
    given = {"source": source, "sink": sink}
    if translator:
        given["translator"] = translator
    return {
        "activityName": name,
        "activityType": "Copy",
        "status": status,
        "activityRunEnd": f"2026-12-20T08:{minute:02}:00.1234567Z",
        "input": given,
        "output": {"rowsRead": rows[0], "rowsCopied": rows[1]},
    }


def call_run(run, kind="ExecutePipeline"):
    return {"activityName": "Call", "activityType": kind, "status": "Succeeded", "output": {"pipelineRunId": run}}


class FakeFabric:
    lakehouse = LAKE

    def __init__(self):
        self.activity_runs = {"run-2": []}
        self.job_runs = [
            {"id": "run-3", "jobType": "Pipeline", "status": "Failed", "startTimeUtc": "2026-12-21T08:00:00"},
            {
                "id": "run-2",
                "jobType": "Pipeline",
                "status": "Completed",
                "startTimeUtc": "2026-12-20T08:00:00.48",
                "endTimeUtc": "2026-12-20T08:10:00.2066667",
            },
        ]
        self.connections = {
            SHOP: FabricConnection(SHOP, "Shop SQL", "SQL", "shop.example.com;shop", False),
            CRM: FabricConnection(CRM, "CRM (live)", "PostgreSQL", "crm.example.com:5432;crm", True),
        }
        self.asked = []

    def item(self, kind, name, workspace=None):
        assert kind == "DataPipeline"
        return PIPELINE if name == "load" else None

    def runs(self, pipeline, workspace=None):
        assert pipeline == PIPELINE
        return self.job_runs

    def activities(self, run, since, until=None, workspace=None):
        self.asked.append((run, since, until, workspace))
        return copy.deepcopy(self.activity_runs.get(run, []))

    def connection(self, wanted):
        if wanted not in self.connections:
            raise ConfigError("There is no such connection, or you can't see it.")
        return self.connections[wanted]


class Loads:
    """A pipeline's runs and the source databases behind its connections."""

    def __init__(self):
        self.fabric = FakeFabric()
        self.tables = {"orders": [Column("order_id", NUMBER), Column("modified_at", STAMP)], "Customers": []}
        self.keys = {"orders": ["order_id"]}
        self.refused = set()
        self.signed_in = []
        self.queries = []
        self.client = FakeClient()

    @property
    def activities(self):
        return self.fabric.activity_runs["run-2"]

    def sign_in(self, connection, spark=None):
        self.signed_in.append(connection.name)
        if connection.name in self.refused:
            raise LoginFailed(f"{connection.name}: the sign-in was refused.")
        if connection.fabric_connection is None:
            return connection
        found = self.fabric.connections[connection.fabric_connection]
        kind = {"SQL": "sqlserver", "PostgreSQL": "postgres"}.get(found.type)
        return replace(connection, type=kind, database="shop", driver="odbc" if kind else "copy")

    def side(self, connection):
        loads = self

        class Side:
            @classmethod
            def tables(cls, client, name):
                loads.queries.append(("tables", connection.name, name))
                return loads.tables

            @classmethod
            def primary_keys(cls, client, name):
                loads.queries.append(("keys", connection.name, name))
                return loads.keys

        return Side

    def draft(self, folder, settings=None, **options):
        return draft_from_pipeline("load", folder, settings, **options)


@pytest.fixture
def loads(monkeypatch):
    fake = Loads()
    monkeypatch.setattr(drafting.platforms, "get_spark", lambda spark=None: None)
    monkeypatch.setattr(drafting, "Fabric", lambda: fake.fabric)
    monkeypatch.setattr(drafting, "sign_in", fake.sign_in)
    monkeypatch.setattr(drafting, "open_client", lambda connection, spark=None: fake.client)
    monkeypatch.setattr(drafting, "side_class", fake.side)
    return fake


def read_back(folder):
    settings = config.load_settings(folder / "dqparity.yml")
    return {table.name: table for table in config.load_checks(folder, settings)}


def text_of(folder, name):
    return (folder / f"{name}.yml").read_text(encoding="utf-8")


def test_a_folder_that_can_be_run_at_once(loads, tmp_path):
    loads.activities.extend(
        [copy_run(), copy_run("customers", "customers", schema=None, name="Copy two", database="Shop")]
    )
    folder = tmp_path / "checks"

    report = loads.draft(folder)

    assert names(report.written) == ["customers.yml", "orders.yml"]
    assert report.without_key == ["customers"] and report.skipped == []
    assert report.settings_file == folder / "dqparity.yml" and report.settings_lines == ""
    settings = config.load_settings(report.settings_file)
    assert list(settings.connections) == ["Shop_SQL"]
    assert settings.connections["Shop_SQL"].fabric_connection == SHOP
    assert not settings.save_results
    written = report.settings_file.read_text(encoding="utf-8")
    assert '# the Fabric connection "Shop SQL"' in written and "# results:" in written and "database:" not in written
    tables = read_back(folder)
    orders, customers = tables["orders"], tables["customers"]
    assert orders.source.connection == "Shop_SQL" and orders.source.relation.table == ("dbo", "orders")
    assert orders.target.relation.table == ("bronze", "orders") and orders.keys == ("order_id",)
    assert "#   column: modified_at" in text_of(folder, "orders")
    # The source's own spelling, and no schema where the Copy gave none.
    assert customers.source.relation.table == ("dbo", "Customers")
    assert customers.target.relation.table == ("customers",)
    # One sign-in and two queries for the schema, whatever the number of tables.
    assert loads.signed_in == ["Shop_SQL"] and len(loads.queries) == 2 and loads.client.closed


def test_the_latest_completed_run_is_read(loads, tmp_path):
    loads.activities.append(copy_run())

    loads.draft(tmp_path, workspace=OTHER_LAKE)

    run, since, until, workspace = loads.fabric.asked[0]
    assert run == "run-2" and workspace == OTHER_LAKE
    assert since.isoformat().startswith("2026-12-19T08:00") and until.isoformat().startswith("2026-12-21T08:10")


def test_a_run_that_the_pipeline_does_not_list(loads, tmp_path):
    loads.fabric.activity_runs["child"] = [copy_run()]

    report = loads.draft(tmp_path, run="child")

    assert len(report.written) == 1 and loads.fabric.asked[0][0] == "child" and loads.fabric.asked[0][2] is None


def test_child_pipelines_at_any_depth_and_without_loops(loads, tmp_path):
    loads.activities.extend([copy_run("a"), call_run("child")])
    loads.fabric.activity_runs["child"] = [copy_run("b"), call_run("grandchild", "InvokePipeline")]
    loads.fabric.activity_runs["grandchild"] = [copy_run("c"), call_run("child"), call_run("run-2")]

    report = loads.draft(tmp_path)

    assert names(report.written) == ["a.yml", "b.yml", "c.yml"]
    assert [asked[0] for asked in loads.fabric.asked] == ["run-2", "child", "grandchild"]


def test_the_latest_copy_into_a_target_wins(loads, tmp_path):
    loads.activities.extend([copy_run(source_table="new", minute=5), copy_run(source_table="old", minute=1)])

    loads.draft(tmp_path)

    assert read_back(tmp_path)["orders"].source.relation.table == ("dbo", "new")


@pytest.mark.parametrize(
    ("translator", "renames"),
    [
        (
            {
                "mappings": [
                    {"source": {"name": "order_id"}, "sink": {"name": "id"}},
                    {"source": {"name": "modified_at"}, "sink": {"name": "Modified_At"}},
                ]
            },
            {"order_id": "id"},
        ),
        ({"mappings": [{"source": {"path": "$['order_id']"}, "sink": {"path": "$.id"}}]}, {"order_id": "id"}),
        ({"columnMappings": {"order_id": "id", "modified_at": "modified_at"}}, {"order_id": "id"}),
        ({"columnMappings": "order_id: id, modified_at: modified_at"}, {"order_id": "id"}),
    ],
)
def test_renames_from_the_column_mapping(loads, tmp_path, translator, renames):
    loads.activities.append(copy_run(translator={"type": "TabularTranslator", **translator}))

    loads.draft(tmp_path)
    orders = read_back(tmp_path)["orders"]

    assert dict(orders.rename) == renames
    assert orders.keys == ("order_id",)


def test_columns_that_the_mapping_leaves_out_are_ignored(loads, tmp_path):
    mapping = {"mappings": [{"source": {"name": "order_id"}, "sink": {"name": "order_id"}}]}
    loads.activities.append(copy_run(translator=mapping))

    loads.draft(tmp_path)

    orders = read_back(tmp_path)["orders"]
    assert tuple(orders.ignore) == ("modified_at",) and orders.keys == ("order_id",)
    assert "cutoff" not in text_of(tmp_path, "orders")


def test_upsert_keys_are_the_keys_under_the_sources_names(loads, tmp_path):
    mapping = {"mappings": [{"source": {"name": "order_id"}, "sink": {"name": "id"}}]}
    upsert = {"upsertSettings": {"keys": ["id"]}}
    loads.keys = {"orders": ["other"]}
    loads.activities.append(copy_run(mode="Upsert", translator=mapping, sink_extra=upsert))

    loads.draft(tmp_path)

    assert read_back(tmp_path)["orders"].keys == ("order_id",)


def relation(loads, folder, activity):
    loads.activities[:] = [activity]
    report = loads.draft(folder, overwrite=True)
    if not report.written:
        return report.skipped[0]
    found = read_back(folder)["orders"].source.relation
    return (found.table, found.filter) if found.table else found.query


ORDERS = ("dbo", "orders")


@pytest.mark.parametrize(
    ("mode", "query", "expected"),
    [
        # A load that replaces the table: what the query says is what the table holds.
        ("OverwriteSchema", "SELECT * FROM dbo.orders", (ORDERS, None)),
        ("Overwrite", "select * from [dbo].[orders] with (nolock) where region = 'x';", (ORDERS, "region = 'x'")),
        ("Overwrite", "SELECT * FROM dbo.orders ORDER BY 1", (ORDERS, None)),
        ("Overwrite", "SELECT a, b FROM dbo.orders WHERE a > 1", "SELECT a, b FROM dbo.orders WHERE a > 1"),
        ("Overwrite", "SELECT * FROM dbo.orders o WHERE o.a > 1", "SELECT * FROM dbo.orders o WHERE o.a > 1"),
        ("Overwrite", "SELECT TOP 5 * FROM dbo.orders ORDER BY a", "SELECT TOP 5 * FROM dbo.orders ORDER BY a"),
        # A load that adds rows picked by a condition: the whole table is compared.
        ("Append", "SELECT * FROM dbo.orders WHERE modified_at > '2026-01-01'", (ORDERS, None)),
        ("Upsert", "SELECT o.* FROM dbo.orders AS o WHERE o.a IN (SELECT a FROM t GROUP BY a)", (ORDERS, None)),
        (None, "SELECT * FROM dbo.orders WHERE a > 1", (ORDERS, None)),
        ("Append", "SELECT a, UPPER(b) AS b FROM dbo.orders WHERE a > 1", "SELECT a, UPPER(b) AS b FROM dbo.orders"),
        ("Append", "SELECT * FROM dbo.orders WHERE at > GETDATE() - 1", (ORDERS, None)),
        # Without a condition nothing is incremental.
        ("Append", "SELECT a, b FROM dbo.orders", "SELECT a, b FROM dbo.orders"),
    ],
)
def test_what_a_query_becomes(loads, tmp_path, mode, query, expected):
    activity = copy_run(source_table=None, query=query, mode=mode)
    if mode is None:
        del activity["input"]["sink"]["tableActionOption"]

    assert relation(loads, tmp_path, activity) == expected


@pytest.mark.parametrize(
    ("mode", "query", "reason"),
    [
        ("Append", "SELECT * FROM a JOIN b ON a.i = b.i WHERE a.i > 1", "loaded in parts"),
        ("Append", "SELECT count(*) AS n FROM dbo.orders WHERE a > 1", "loaded in parts"),
        ("Append", "SELECT * FROM dbo.orders WHERE a > 1 UNION SELECT * FROM dbo.old", "loaded in parts"),
        ("Overwrite", "SELECT * FROM dbo.orders WHERE at > DATEADD(day, -1, GETDATE())", "current time"),
        ("Overwrite", "WITH x AS (SELECT 1 AS a) SELECT * FROM x", "starts with WITH"),
        ("Overwrite", "EXEC dbo.load_orders", "starts with EXEC"),
        ("Overwrite", "DECLARE @a int = 1; SELECT @a AS a", "more than one statement"),
        ("Overwrite", "SELECT * FROM dbo.orders WHERE ?AdfTabularPartitionName", "placeholders"),
    ],
)
def test_queries_that_cannot_be_checked(loads, tmp_path, mode, query, reason):
    found = relation(loads, tmp_path, copy_run(source_table=None, query=query, mode=mode))

    assert found.startswith("bronze.orders: ") and reason in found
    assert "dbo." not in found  # the query is never shown


def test_an_incremental_load_is_told_to_the_user(loads, tmp_path):
    loads.activities.append(copy_run(query="SELECT * FROM dbo.orders WHERE a > 5", mode="Append"))

    report = loads.draft(tmp_path)

    assert "bronze.orders is loaded in parts" in str(report)
    assert text_of(tmp_path, "orders").startswith("# The pipeline adds to this table")
    assert read_back(tmp_path)["orders"].keys == ("order_id",)


def test_a_full_load_followed_by_the_new_rows(loads, tmp_path):
    loads.activities.extend(
        [
            copy_run(source_table="other", minute=0),
            copy_run(minute=1),
            copy_run(query="SELECT * FROM dbo.orders WHERE a > 5", mode="Append", minute=2),
        ]
    )

    loads.draft(tmp_path)

    found = read_back(tmp_path)["orders"].source.relation
    assert found.table == ORDERS and found.filter is None


def test_different_sources_added_to_one_table_are_not_checked(loads, tmp_path):
    loads.activities.extend([copy_run(mode="Append"), copy_run(source_table="archive", mode="Append", minute=1)])

    report = loads.draft(tmp_path)

    assert report.written == [] and "different sources" in report.skipped[0]


@pytest.mark.parametrize(
    "selected",
    [
        "*, GETUTCDATE() AS [loaded at]",
        "id, CAST(GETDATE() AS date) AS [loaded at], b",
        "id, CONVERT(varchar(10), SYSDATETIME(), 120) [loaded at]",
        "[loaded at] = DATEADD(day, 0, GETDATE()), id",
    ],
)
def test_a_current_time_column_is_ignored(loads, tmp_path, selected):
    loads.activities.append(copy_run(source_table=None, query=f"SELECT {selected} FROM dbo.orders"))

    loads.draft(tmp_path)

    assert tuple(read_back(tmp_path)["orders"].ignore) == ("loaded at",)


def test_partition_conditions_are_filled_in(loads, tmp_path):
    query = "SELECT * FROM dbo.orders WHERE ?AdfDynamicRangePartitionCondition AND a > 1"

    assert relation(loads, tmp_path, copy_run(source_table=None, query=query)) == (ORDERS, "1=1 AND a > 1")


def test_names_and_queries_with_awkward_text_come_back_unchanged(loads, tmp_path):
    query = (
        "SELECT [a b], '${x}' AS [#1], N'say \"hi\": yes # no' AS t\n"
        "FROM dbo.orders\n"
        "WHERE note <> 'it''s ${y}'  -- kept\n"
        "  AND é = 'ü'"
    )
    loads.activities.append(copy_run("o'dd: #${t}", source_table=None, query=query, schema="my schema"))

    report = loads.draft(tmp_path)

    table = read_back(tmp_path)["o'dd: #${t}"]
    assert table.source.relation.query == query
    assert table.target.relation.table == ("my schema", "o'dd: #${t}")
    written = report.written[0].read_text(encoding="utf-8")
    assert "  query: |-\n    SELECT [a b]," in written
    assert "hi" not in str(report)


@pytest.mark.parametrize(
    "query", ["SELECT a\r\nFROM t  \r\n", "SELECT 'a \n b' AS x  \nFROM t", "SELECT '\u2028' AS a\nFROM t"]
)
def test_line_ends_in_queries(loads, tmp_path, query):
    loads.activities.append(copy_run(source_table=None, query=query))

    loads.draft(tmp_path)

    expected = "SELECT a\nFROM t" if "\r" in query else query
    assert read_back(tmp_path)["orders"].source.relation.query == expected


@pytest.mark.parametrize(
    "kind", [f"{name}Source" for name in ("Oracle", "MySql", "PostgreSql", "Snowflake", "GoogleBigQueryV2", "SapHana")]
)
def test_sources_of_other_databases(loads, tmp_path, kind):
    # A type that dqparity can only copy, with its table given as tableName.
    loads.fabric.connections[SHOP] = FabricConnection(SHOP, "other", "Oracle", "host", False)
    activity = copy_run(source_table=None, kind=kind, database=None)
    activity["input"]["source"]["datasetSettings"]["typeProperties"] = {"tableName": "SALES.ORDERS"}
    loads.activities.append(activity)

    report = loads.draft(tmp_path)

    assert read_back(tmp_path)["orders"].source.relation.table == ("SALES", "ORDERS")
    assert report.without_key == ["bronze.orders"] and "can only copy" in str(report)
    assert loads.queries == []


def test_a_postgres_name_in_a_query_is_in_lower_case(loads, tmp_path):
    loads.tables, loads.keys = {"order lines": []}, {}
    query = 'SELECT * FROM Public."order lines"'
    loads.activities.append(
        copy_run(source_table=None, query=query, connection=CRM, kind="PostgreSqlSource", database="crm")
    )

    loads.draft(tmp_path)

    assert read_back(tmp_path)["orders"].source.relation.table == ("Public", "order lines")
    loads.refused.add("CRM_live")
    settings = Settings(connections={"CRM_live": ConnectionSpec("CRM_live", type="postgres", fabric_connection=CRM)})
    loads.draft(tmp_path, settings, overwrite=True)
    assert read_back(tmp_path)["orders"].source.relation.table == ("public", "order lines")


def test_a_refused_sign_in_leaves_out_the_keys_only(loads, tmp_path):
    loads.refused.add("Shop_SQL")
    loads.activities.extend([copy_run(), copy_run("b", "b")])

    report = loads.draft(tmp_path)

    assert report.without_key == ["bronze.b", "bronze.orders"]
    assert loads.signed_in == ["Shop_SQL"] and "Keys weren't read from Shop_SQL" in str(report)
    assert read_back(tmp_path)["orders"].keys == ()


def test_a_connection_that_cannot_be_seen(loads, tmp_path):
    del loads.fabric.connections[SHOP]
    loads.refused.add("source_aaaaaaaa")
    loads.activities.append(copy_run())

    report = loads.draft(tmp_path)

    assert "no such connection" in str(report)
    settings = config.load_settings(tmp_path / "dqparity.yml")
    assert settings.connections["source_aaaaaaaa"].database == "shop"


def test_an_existing_settings_file_is_never_changed(loads, tmp_path):
    mine = "connections:\n  mine: {fabric_connection: shop sql}\n"
    (tmp_path / "dqparity.yml").write_text(mine, encoding="utf-8")
    loads.activities.extend([copy_run(), copy_run("people", "people", connection=CRM, database="crm")])

    report = loads.draft(tmp_path / "checks", overwrite=True)

    assert (tmp_path / "dqparity.yml").read_text(encoding="utf-8") == mine
    assert report.settings_file is None
    assert report.settings_lines.splitlines() == [
        '  CRM_live:  # the Fabric connection "CRM (live)"',
        f'    fabric_connection: "{CRM}"',
    ]
    assert "Add these lines under connections:" in str(report)
    assert "connection: mine" in text_of(tmp_path / "checks", "orders")


def test_another_database_of_the_same_connection_gets_its_own_entry(loads, tmp_path):
    loads.activities.extend([copy_run(), copy_run("b", "b", database="second")])

    loads.draft(tmp_path)

    settings = config.load_settings(tmp_path / "dqparity.yml")
    databases = {name: spec.database for name, spec in settings.connections.items()}
    assert databases == {"Shop_SQL": "second", "Shop_SQL_2": ""}


def mysql_copy(database, name="orders", **options):
    given = {"connection": SHOP, "kind": "MySqlSource", "database": database} | options
    return copy_run(name, name, **given)


def test_a_mysql_copy_from_another_database_names_it_with_the_table(loads, tmp_path):
    loads.fabric.connections[SHOP] = FabricConnection(SHOP, "Shop MySQL", "MySql", "host;shop", True)
    loads.refused.add("Shop_MySQL")
    first = mysql_copy("archive")
    del first["input"]["source"]["datasetSettings"]["typeProperties"]["schema"]
    second = mysql_copy("shop", "b")
    loads.activities.extend([first, second])

    loads.draft(tmp_path)

    settings = config.load_settings(tmp_path / "dqparity.yml")
    assert {name: spec.database for name, spec in settings.connections.items()} == {"Shop_MySQL": ""}
    assert read_back(tmp_path)["orders"].source.relation.table == ("archive", "orders")


def test_a_postgres_copy_from_another_database_never_reads_the_connections_own(loads, tmp_path):
    loads.activities.append(copy_run(connection=CRM, kind="PostgreSqlSource", database="other"))

    report = loads.draft(tmp_path)

    assert config.load_settings(tmp_path / "dqparity.yml").connections["CRM_live"].database == "other"
    assert "was copied from the database other, but the Fabric connection names crm" in str(report)


def test_a_second_draft_keeps_files_and_uses_the_entries(loads, tmp_path):
    loads.activities.append(copy_run())
    loads.draft(tmp_path)

    report = loads.draft(tmp_path)

    assert names(report.kept) == ["orders.yml"] and report.written == []
    assert report.settings_file is None and report.settings_lines == ""


def test_a_source_that_is_a_fabric_item(loads, tmp_path):
    activity = copy_run(connection=None, database=None, kind="DataWarehouseSource")
    activity["input"]["source"]["datasetSettings"]["linkedService"] = {
        "name": "wh",
        "properties": {"type": "DataWarehouse", "typeProperties": {"endpoint": "x.example.com", "artifactId": "1"}},
    }
    loads.activities.append(activity)

    report = loads.draft(tmp_path)

    spec = config.load_settings(tmp_path / "dqparity.yml").connections["wh"]
    assert (spec.server, spec.database) == ("x.example.com", "wh")
    assert "wh is a Fabric item" in str(report)
    assert read_back(tmp_path)["orders"].keys == ("order_id",)


def files_sink():
    activity = copy_run("files")
    activity["input"]["sink"] = {"type": "ParquetSink", "datasetSettings": {"type": "Parquet"}}
    return activity


def file_source():
    activity = copy_run("from_files")
    activity["input"]["source"]["type"] = "DelimitedTextSource"
    return activity


def test_what_gets_no_file_says_why_and_stops_nothing(loads, tmp_path):
    secure = copy_run(name="Copy secure")
    secure["input"] = {"SecureInput": "**********"}
    no_endpoint = copy_run("item", connection=None, kind="DataWarehouseSource", database=None)
    procedure = copy_run("procedure")
    procedure["input"]["source"]["sqlReaderStoredProcedureName"] = "p"
    mongo = copy_run("documents", kind="MongoDbV2Source")
    failed = copy_run("broken", status="Failed", name="Copy broken")
    loads.activities.extend(
        [secure, secure, files_sink(), file_source(), no_endpoint, procedure, mongo, failed, copy_run()]
    )

    report = loads.draft(tmp_path)

    assert names(report.written) == ["documents.yml", "from_files.yml", "orders.yml"]
    reasons = "\n".join(report.skipped)
    for expected in (
        "Copy secure: its input is hidden",
        "Copy one: it doesn't write a lakehouse table (its target is ParquetSink)",
        "bronze.item: its source is a Fabric item",
        "bronze.procedure: it reads a stored procedure",
        "bronze.broken: its Copy didn't succeed",
    ):
        assert expected in reasons
    assert len(report.skipped) == 5
    written = config.load_checks(tmp_path / "documents.yml", config.load_settings(None))[0]
    assert written.source.relation.copy["source"]["type"] == "MongoDbV2Source" and written.source.connection is None


def test_fewer_rows_written_than_read(loads, tmp_path):
    loads.activities.append(copy_run(rows=(100, 98)))

    report = loads.draft(tmp_path)

    assert report.fewer_rows == ["bronze.orders: read 100, wrote 98"]
    assert "fewer rows" in str(report)


def test_the_same_table_name_in_two_schemas(loads, tmp_path):
    loads.activities.extend([copy_run(schema="a"), copy_run(schema="b")])

    report = loads.draft(tmp_path)

    assert names(report.written) == ["a.orders.yml", "b.orders.yml"]
    assert set(read_back(tmp_path)) == {"a.orders", "b.orders"}


def test_tables_of_another_lakehouse(loads, tmp_path):
    loads.activities.extend([copy_run(), copy_run("b", "b", lake=OTHER_LAKE)])

    report = loads.draft(tmp_path)

    assert names(report.written) == ["orders.yml"] and "in the lakehouse lake" in report.skipped[0]
    loads.activities[:] = [copy_run(lake=OTHER_LAKE)]
    report = loads.draft(tmp_path, overwrite=True)
    assert len(report.written) == 1 and "Attach it" in str(report)


def test_a_table_that_fails_does_not_stop_the_others(loads, tmp_path, monkeypatch):
    original = drafting._pipeline_check

    def check(plan, *arguments):
        if plan.copy.table == "a":
            raise RuntimeError("boom")
        return original(plan, *arguments)

    monkeypatch.setattr(drafting, "_pipeline_check", check)
    loads.activities.extend([copy_run("a"), copy_run("b", "b")])

    report = loads.draft(tmp_path)

    assert names(report.written) == ["b.yml"] and report.skipped[0].startswith("bronze.a: ")


@pytest.mark.parametrize(
    ("change", "message"),
    [
        (lambda fabric: setattr(fabric, "job_runs", fabric.job_runs[:1]), "no completed run"),
        (lambda fabric: None, "No activities are kept"),
        (lambda fabric: fabric.activity_runs["run-2"].append(call_run("gone")), "no Copy activity"),
    ],
)
def test_runs_with_nothing_to_draft(loads, tmp_path, change, message):
    change(loads.fabric)

    with pytest.raises(DQParityError, match=message):
        loads.draft(tmp_path / "checks")

    assert not (tmp_path / "checks").exists()


def test_an_unknown_pipeline(loads, tmp_path):
    with pytest.raises(DQParityError, match="no pipeline called other"):
        draft_from_pipeline("other", tmp_path)


def test_a_workspace_is_given_by_its_id(loads, tmp_path):
    with pytest.raises(ConfigError, match="workspace's ID"):
        loads.draft(tmp_path, workspace="My workspace")


def test_draft_from_pipeline_is_exported():
    import dqparity

    assert dqparity.draft_from_pipeline is draft_from_pipeline


def test_map_tables_takes_its_pairs_from_the_pipeline(loads):
    loads.activities.append(copy_run())

    tables = dqparity.map_tables(pipeline="load")
    settings, specs, rest = tables.for_run(None, None)

    assert list(tables) == ["orders"] and specs[0].keys == ("order_id",) and rest == []
    assert specs[0].target.relation.table == ("bronze", "orders")
    assert settings.connections[specs[0].source.connection].fabric_connection == SHOP


def rest_copy(table="rest", mode="OverwriteSchema", **settings):
    activity = copy_run(table, mode=mode, kind="RestSource", translator=None)
    activity["input"]["source"].update(settings)
    return activity


def test_a_copy_that_is_not_a_database_is_written_as_it_was(loads, tmp_path):
    activity = rest_copy(requestMethod="GET", paginationRules={"AbsoluteUrl": "$.next"}, note="@x ${y}")
    activity["input"]["source"]["datasetSettings"]["annotations"] = []
    activity["input"]["translator"] = {"type": "TabularTranslator", "mappings": []}
    activity["input"]["enableStaging"] = True
    activity["input"]["sink"]["upsertSettings"] = {"keys": ["id"]}
    loads.activities.append(activity)

    loads.draft(tmp_path)

    check = config.load_checks(tmp_path / "rest.yml", config.load_settings(None))[0]
    copy = check.source.relation.copy
    assert copy["source"]["note"] == "@x ${y}" and copy["enableStaging"] is True and copy["translator"]
    assert "annotations" not in copy["source"]["datasetSettings"] and check.keys == ("id",)
    assert check.source.relation.what.startswith("Rest ")


@pytest.mark.parametrize(
    ("settings", "why"),
    [
        ({"additionalHeaders": "x: 1"}, "may hold a secret"),
        ({"password": "p"}, "may hold a secret"),
        ({"url": "https://x?sig=abc"}, "looks like a secret"),
        ({"requestMethod": "POST"}, "only reads"),
        ({"query": "DELETE FROM t"}, "isn't a single read"),
        ({"storeSettings": {"deleteFilesAfterCompletion": True}}, "it only reads"),
    ],
)
def test_a_copy_that_must_not_be_kept(loads, tmp_path, settings, why):
    loads.activities.append(rest_copy(**settings))

    report = loads.draft(tmp_path)

    assert report.written == [] and why in report.skipped[0] and report.skipped[0].startswith("bronze.rest: ")


def test_a_copy_that_adds_rows_is_only_suggested(loads, tmp_path):
    loads.activities.append(rest_copy(mode="Append"))

    report = loads.draft(tmp_path)
    assert report.written == [] and "this load adds rows" in report.skipped[0]

    tables = dqparity.map_tables(pipeline="load")
    assert list(tables) == ["rest"]
    assert "suggested: this load adds rows" in str(tables) and "no keys" in str(tables)
    path = tmp_path / "map.yml"
    tables["rest"] = {"keys": ["id"]}
    tables.save(path)
    again = dqparity.load_map(path)
    again.accept()
    spec = again.for_run(None, None)[1][0]
    assert spec.source.relation.copy["source"]["type"] == "RestSource" and spec.keys == ("id",)
    assert spec.target.relation.table == ("bronze", "rest")
