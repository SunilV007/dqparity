"""Sources that dqparity has no SQL for: files that a pipeline loads, Power Query, and a Fabric warehouse as target.

Runs in a Fabric notebook with a default lakehouse that has schemas. The files, tables and pipeline made here are
deleted afterwards.
"""

from __future__ import annotations

import json
import os
import time
import urllib.request
from uuid import uuid4

import pytest
from test_drafting_live import Warehouse

import dqparity
from dqparity.connections.auth import notebook_token
from dqparity.connections.fabric import Fabric
from dqparity.errors import CheckFailed
from dqparity.model import Status

pytestmark = pytest.mark.live

ROWS = [(number, f"name {number}", number * 7 / 4, f"2026-01-{1 + number % 28:02d}") for number in range(1, 41)]


def _expression(value):
    return {"value": value, "type": "Expression"}


class Loaded:
    """Files in the lakehouse and a pipeline that loads them into tables of a schema of their own."""

    def __init__(self, spark) -> None:
        self.fabric = Fabric()
        name = uuid4().hex[:8]
        self.spark = spark
        self.folder = f"lp_sources_{name}"
        self.schema = f"lp_sources_{name}"
        self.name = f"dqparity_sources_{name}"
        self.pipelines: list[str] = []
        self.has_warehouse = bool(os.environ.get("DQPARITY_TEST_WAREHOUSE_SERVER"))

    def files(self) -> None:
        import notebookutils

        header = "id,name,amount,made\n"
        lines = "".join(f"{number},{text},{amount},{day}\n" for number, text, amount, day in ROWS)
        notebookutils.fs.put(f"Files/{self.folder}/orders.csv", header + lines, True)
        records = [{"id": n, "name": t, "amount": a, "made": d} for n, t, a, d in ROWS]
        notebookutils.fs.put(f"Files/{self.folder}/events.json", "\n".join(map(json.dumps, records)), True)
        frame = self.spark.createDataFrame(ROWS, "id int, name string, amount double, made string")
        frame.coalesce(1).write.mode("overwrite").parquet(f"Files/{self.folder}/parts")

    def _lakehouse(self, root):
        ids = {"workspaceId": self.fabric.workspace, "artifactId": self.fabric.lakehouse, "rootFolder": root}
        return {"name": "lakehouse", "properties": {"type": "Lakehouse", "typeProperties": ids}}

    def copy(self, activity, kind, table, *, file=None, folder=None, mode="OverwriteSchema", translator=None):
        location = {"type": "LakehouseLocation", "folderPath": "/".join(filter(None, [self.folder, folder]))}
        if file:
            location["fileName"] = file
        properties = {"location": location}
        if kind == "DelimitedText":
            properties |= {"columnDelimiter": ",", "firstRowAsHeader": True, "quoteChar": '"', "escapeChar": "\\"}
        store = {"type": "LakehouseReadSettings", "recursive": True}
        if folder:
            store["wildcardFileName"] = "*.parquet"
        source = {
            "type": f"{kind}Source",
            "storeSettings": store,
            "datasetSettings": {
                "type": kind,
                "typeProperties": properties,
                "schema": [],
                "linkedService": self._lakehouse("Files"),
            },
        }
        if kind != "Parquet":
            source["formatSettings"] = {"type": f"{kind}ReadSettings"}
        sink = {
            "type": "LakehouseTableSink",
            "tableActionOption": mode,
            "datasetSettings": {
                "type": "LakehouseTable",
                "schema": [],
                "typeProperties": {"schema": self.schema, "table": table},
                "linkedService": self._lakehouse("Tables"),
            },
        }
        copied = {"source": source, "sink": sink}
        if translator:
            copied["translator"] = translator
        return {"name": activity, "type": "Copy", "dependsOn": [], "typeProperties": copied}

    def definition(self):
        columns = [("id", "Int32"), ("name", "String"), ("amount", "Double"), ("made", "DateTime")]
        renamed = {"id": "order_id", "made": "made_on"}
        translator = {
            "type": "TabularTranslator",
            "mappings": [
                {"source": {"name": name, "type": "String"}, "sink": {"name": renamed.get(name, name), "type": kind}}
                for name, kind in columns
            ],
        }
        csv = {"file": "orders.csv"}
        return {
            "properties": {
                "activities": [
                    self.copy("Copy typed", "DelimitedText", "orders", translator=translator, **csv),
                    self.copy("Copy plain", "DelimitedText", "raw_orders", **csv),
                    self.copy("Copy json", "Json", "events", file="events.json"),
                    self.copy("Copy parquet", "Parquet", "parts", folder="parts"),
                    self.copy("Add rows", "DelimitedText", "added", mode="Append", **csv),
                ]
            }
        }

    def _run(self, name, definition):
        pipeline = self.fabric.pipeline(name, definition)
        self.pipelines.append(pipeline)
        run = self.fabric.start(pipeline, {})
        end = time.monotonic() + 900
        while time.monotonic() < end:
            status, reason = self.fabric.run_state(pipeline, run)
            if status in ("Completed", "Failed", "Cancelled"):
                assert status == "Completed", reason
                return
            time.sleep(5)
        raise AssertionError("the pipeline run didn't finish")

    def load(self) -> None:
        self.spark.sql(f"CREATE SCHEMA IF NOT EXISTS {self.schema}")
        self.files()
        self._run(self.name, self.definition())
        if self.has_warehouse:
            warehouse = Warehouse(self.fabric)
            copies = []
            for table in ("customers", "orders"):
                activity = warehouse.copy(f"Copy {table}", table, table={"schema": "dbo", "table": table})
                activity["typeProperties"]["sink"]["datasetSettings"]["typeProperties"]["schema"] = f"{self.schema}_wh"
                copies.append(activity)
            self.spark.sql(f"CREATE SCHEMA IF NOT EXISTS {self.schema}_wh")
            self._run(f"{self.name}_wh", {"properties": {"activities": copies}})

    def delete(self) -> None:
        import notebookutils

        for pipeline in self.pipelines:
            url = f"https://api.fabric.microsoft.com/v1/workspaces/{self.fabric.workspace}/items/{pipeline}"
            headers = {"Authorization": f"Bearer {notebook_token('pbi')}"}
            urllib.request.urlopen(urllib.request.Request(url, method="DELETE", headers=headers), timeout=60).close()
        notebookutils.fs.rm(f"Files/{self.folder}", True)
        for schema in (self.schema, f"{self.schema}_wh"):
            self.spark.sql(f"DROP SCHEMA IF EXISTS {schema} CASCADE")


@pytest.fixture(scope="module")
def loaded(spark):
    try:
        made = Loaded(spark)
    except Exception:
        pytest.skip("this runs in a Fabric notebook")
    try:
        made.load()
        yield made
    finally:
        made.delete()


@pytest.fixture(scope="module")
def spark():
    pyspark = pytest.importorskip("pyspark.sql")
    session = pyspark.SparkSession.getActiveSession()
    if session is None:
        pytest.skip("no Spark session: run this on the test bench")
    return session


def _temporary_tables(fabric):
    """What is left of the temporary tables that checks make."""
    import notebookutils

    found = []
    base = f"abfss://{fabric.lakehouse_workspace}@onelake.dfs.fabric.microsoft.com/{fabric.lakehouse}"
    for folder in (f"{base}/Tables", f"{base}/Tables/dbo", f"{base}/Files/dqparity"):
        if notebookutils.fs.exists(folder):
            names = [item.name for item in notebookutils.fs.ls(folder)]
            found += [name for name in names if name.startswith("dqparity_copy_")]
    return set(found)


def _said(result):
    """What isn't a plain pass, short enough to read in a failed run."""
    return [
        (table.name, check.check, check.status.value, check.message[:200])
        for table in result.tables
        for check in table.checks
        if check.status is not Status.PASS
    ]


def _statuses(result):
    return {table.name: table.status for table in result.tables}


def test_files_that_a_pipeline_loads(loaded, spark, tmp_path):
    before = _temporary_tables(loaded.fabric)

    tables = dqparity.map_tables(pipeline=loaded.name, spark=spark)

    print(tables)
    states = {entry.name: entry.state for entry in tables._entries}
    assert states == {
        "orders": "matched",
        "raw_orders": "matched",
        "events": "matched",
        "parts": "matched",
        "added": "suggested",
    }
    tables["events"] = {"keys": ["id"]}
    tables["parts"] = {"source": {"filter": "id <= 20"}, "target": {"filter": "id <= 20"}}
    tables.accept()
    result = dqparity.run(tables, spark=spark, results=False, verbose=False)
    assert set(_statuses(result).values()) == {Status.PASS}, _said(result)
    assert len(result.tables) == 5 and _temporary_tables(loaded.fabric) == before

    spark.sql(f"DELETE FROM {loaded.schema}.orders WHERE order_id = '7'")
    spark.sql(f"UPDATE {loaded.schema}.events SET amount = amount + 1 WHERE id = 9")
    spark.sql(f"UPDATE {loaded.schema}.parts SET name = reverse(name) WHERE id = 3")  # as long as before, and no keys
    report = tmp_path / "files.html"
    with pytest.raises(CheckFailed) as raised:
        dqparity.run(tables, spark=spark, results=False, report=report)
    wrong = {name for name, status in _statuses(raised.value.result).items() if status is not Status.PASS}
    assert wrong == {"orders", "events", "parts"}, _said(raised.value.result)
    events = next(table for table in raised.value.result.tables if table.name == "events")
    assert [(item.kind, item.keys, item.column) for item in events.mismatches] == [("different", {"id": "9"}, "amount")]
    assert "one missing and one extra" in report.read_text(encoding="utf-8")

    path = tmp_path / "map.yml"
    tables.save(path)
    again = dqparity.run(str(path), spark=spark, results=False, raise_on_fail=False, verbose=False)
    assert _statuses(again) == _statuses(raised.value.result)
    assert _temporary_tables(loaded.fabric) == before


M = """let t = #table(type table [id = Int64.Type, name = nullable text, amount = nullable Currency.Type,
 price = nullable number, made = nullable date, at = nullable datetime],
 {{1, "a b", 1.5, 2.25, #date(2026,1,2), #datetime(2026,1,2,3,4,5)}, {2, null, null, null, null, null},
 {3, "é", -10, 0.1, #date(1999,12,31), #datetime(1999,12,31,23,59,59)}}) in t"""


def test_power_query(loaded, spark):
    table = f"{loaded.schema}.pq"
    spark.sql(
        f"CREATE TABLE {table} AS SELECT * FROM VALUES "
        "(1L, 'a b', CAST(1.5 AS decimal(19,4)), 2.25D, DATE'2026-01-02', TIMESTAMP_NTZ'2026-01-02 03:04:05'), "
        "(2L, NULL, NULL, NULL, NULL, NULL), "
        "(3L, 'é', CAST(-10 AS decimal(19,4)), 0.1D, DATE'1999-12-31', TIMESTAMP_NTZ'1999-12-31 23:59:59') "
        "AS t(id, name, amount, price, made, at)"
    )
    check = {"name": "pq", "source": {"power_query": M}, "target": {"table": table}, "keys": ["id"], "recheck": False}
    options = {"spark": spark, "results": False, "raise_on_fail": False, "verbose": False}
    before = _temporary_tables(loaded.fabric)

    result = dqparity.run(check, **options)

    import notebookutils

    if getattr(notebookutils, "powerquery", None) is None:
        assert result.status is Status.ERROR and "no Power Query" in result.tables[0].checks[0].message
        return
    # Power Query gives the date as a date-time, which is said.
    assert result.status is Status.WARN and [check for _, check, _, _ in _said(result)] == ["schema"], _said(result)
    spark.sql(f"UPDATE {table} SET amount = 2 WHERE id = 1")
    result = dqparity.run(check, **options)
    assert result.status is Status.FAIL, _said(result)
    assert [(item.keys, item.column) for item in result.tables[0].mismatches] == [({"id": "1"}, "amount")]
    for wrong in ('let x = 1/"a" in x', "let x = ( in x"):
        broken = {**check, "source": {"power_query": wrong}}
        result = dqparity.run(broken, **options)
        assert result.status is Status.ERROR, _said(result)
        assert "Power Query couldn't run the query" in result.tables[0].checks[0].message
    assert _temporary_tables(loaded.fabric) == before


def _statuses(result):
    return {table.name: table.status for table in result.tables}


def test_a_warehouse_as_target_of_a_lakehouse_schema(loaded, spark, tmp_path):
    if not loaded.has_warehouse:
        pytest.skip("set DQPARITY_TEST_WAREHOUSE and DQPARITY_TEST_WAREHOUSE_SERVER to run this")
    server, database = os.environ["DQPARITY_TEST_WAREHOUSE_SERVER"], os.environ["DQPARITY_TEST_WAREHOUSE"]
    settings = {"connections": {"wh": {"server": server, "database": database}}}

    tables = dqparity.map_tables(
        None, "dbo", source_schema=f"{loaded.schema}_wh", target_connection="wh", settings=settings, spark=spark
    )

    assert {entry.name: entry.state for entry in tables._entries} == {"customers": "matched", "orders": "matched"}
    tables["orders"] = {"keys": ["order_id"]}
    result = dqparity.run(tables, spark=spark, results=False, raise_on_fail=False, verbose=False)
    assert set(_statuses(result).values()) == {Status.PASS}, _said(result)

    # Saved before any table is set, loaded, confirmed and run: still the warehouse on the Fabric side.
    fresh = dqparity.map_tables(
        None, "dbo", source_schema=f"{loaded.schema}_wh", target_connection="wh", settings=settings, spark=spark
    )
    fresh.save(tmp_path / "fresh.yml")
    reloaded = dqparity.load_map(tmp_path / "fresh.yml")
    reloaded.accept()
    result = dqparity.run(reloaded, spark=spark, results=False, raise_on_fail=False, verbose=False)
    assert set(_statuses(result).values()) == {Status.PASS}, _said(result)
    assert all(table.target.startswith("wh:") for table in result.tables), [t.target for t in result.tables]

    spark.sql(f"DELETE FROM {loaded.schema}_wh.orders WHERE order_id = 1")
    path = tmp_path / "wh.yml"
    tables.save(path)
    result = dqparity.run(str(path), spark=spark, results=False, raise_on_fail=False, verbose=False)
    assert _statuses(result) == {"customers": Status.PASS, "orders": Status.FAIL}, _said(result)
    orders = next(table for table in result.tables if table.name == "orders")
    assert [item.kind for item in orders.mismatches] == ["extra_in_target"]
