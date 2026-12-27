"""Drafting against real Fabric: pipelines that load a warehouse's tables into the lakehouse, and their runs.

Runs in a Fabric notebook with a default lakehouse that has schemas, with DQPARITY_TEST_WAREHOUSE (its name) and
DQPARITY_TEST_WAREHOUSE_SERVER set, and the tables dbo.orders, dbo.customers and dbo.t in that warehouse.
The pipelines and lakehouse tables made here are deleted afterwards.
"""

from __future__ import annotations

import os
import sys
import time
import urllib.request

import pytest

import dqparity
from dqparity import config
from dqparity.connections.auth import notebook_token
from dqparity.connections.fabric import Fabric

pytestmark = pytest.mark.live

# Named after the Python version, so that two runtimes can run this at the same time.
RUNTIME = f"py3{sys.version_info.minor}"
SCHEMA = f"dqparity_draft_test_{RUNTIME}"
EACH, CHILD, PARENT = (f"dqparity_drafttest_{name}_{RUNTIME}" for name in ("each", "child", "parent"))


def _expression(value):
    return {"value": value, "type": "Expression"}


class Warehouse:
    def __init__(self, fabric):
        self.fabric = fabric
        self.server = os.environ["DQPARITY_TEST_WAREHOUSE_SERVER"]
        self.name = os.environ["DQPARITY_TEST_WAREHOUSE"]
        self.id = fabric.item("Warehouse", self.name)

    def copy(self, name, sink, *, table=None, query=None, mode="OverwriteSchema", translator=None, after=None):
        place = {"workspaceId": self.fabric.workspace, "artifactId": self.id, "endpoint": self.server}
        source = {
            "type": "DataWarehouseSource",
            "datasetSettings": {
                "type": "DataWarehouseTable",
                "schema": [],
                "typeProperties": table or {},
                "linkedService": {"name": self.name, "properties": {"type": "DataWarehouse", "typeProperties": place}},
            },
        }
        if query:
            source["sqlReaderQuery"] = query
        lakehouse = {
            "workspaceId": self.fabric.workspace,
            "artifactId": self.fabric.lakehouse,
            "rootFolder": "Tables",
        }
        properties = {
            "source": source,
            "sink": {
                "type": "LakehouseTableSink",
                "tableActionOption": mode,
                "datasetSettings": {
                    "type": "LakehouseTable",
                    "schema": [],
                    "typeProperties": {"schema": SCHEMA, "table": sink},
                    "linkedService": {
                        "name": "lakehouse",
                        "properties": {"type": "Lakehouse", "typeProperties": lakehouse},
                    },
                },
            },
        }
        if translator:
            properties["translator"] = translator
        depends = [{"activity": after, "dependencyConditions": ["Succeeded"]}] if after else []
        return {"name": name, "type": "Copy", "dependsOn": depends, "typeProperties": properties}


def _definitions(warehouse, child_id):
    each = warehouse.copy(
        "Copy one",
        _expression("@item().name"),
        table={"schema": "dbo", "table": _expression("@item().name")},
    )
    loop = {
        "name": "Each table",
        "type": "ForEach",
        "dependsOn": [],
        "typeProperties": {"items": _expression("@pipeline().parameters.tables"), "activities": [each]},
    }
    renames = {
        "type": "TabularTranslator",
        "mappings": [
            {"source": {"name": "customer_id"}, "sink": {"name": "id"}},
            {"source": {"name": "name"}, "sink": {"name": "full_name"}},
        ],
    }
    child = [
        warehouse.copy("Copy mapped", "mapped", table={"schema": "dbo", "table": "customers"}, translator=renames),
        warehouse.copy("Copy filtered", "first_orders", query="SELECT * FROM dbo.orders WHERE order_id <= 500"),
    ]
    call = {
        "name": "Run child",
        "type": "ExecutePipeline",
        "dependsOn": [],
        "typeProperties": {
            "pipeline": {"referenceName": child_id, "type": "PipelineReference"},
            "waitOnCompletion": True,
        },
    }
    parent = [
        warehouse.copy("Load first", "grown", query="SELECT * FROM dbo.orders WHERE order_id <= 1000"),
        warehouse.copy(
            "Load rest",
            "grown",
            query="SELECT * FROM dbo.orders WHERE order_id > 1000",
            mode="Append",
            after="Load first",
        ),
        call,
    ]
    return {
        EACH: {"properties": {"activities": [loop], "parameters": {"tables": {"type": "array"}}}},
        CHILD: {"properties": {"activities": child}},
        PARENT: {"properties": {"activities": parent}},
    }


def _run(fabric, pipeline, parameters):
    run = fabric.start(pipeline, parameters)
    end = time.monotonic() + 600
    while time.monotonic() < end:
        status, reason = fabric.run_state(pipeline, run)
        if status in ("Completed", "Failed", "Cancelled"):
            assert status == "Completed", reason
            return
        time.sleep(5)
    raise AssertionError("the pipeline run didn't finish")


def _delete_item(fabric, item):
    request = urllib.request.Request(
        f"https://api.fabric.microsoft.com/v1/workspaces/{fabric.workspace}/items/{item}",
        method="DELETE",
        headers={"Authorization": f"Bearer {notebook_token('pbi')}"},
    )
    urllib.request.urlopen(request, timeout=60).close()


@pytest.fixture(scope="module")
def loaded(spark):
    """The pipelines, after one run each."""
    if not os.environ.get("DQPARITY_TEST_WAREHOUSE_SERVER"):
        pytest.skip("set DQPARITY_TEST_WAREHOUSE and DQPARITY_TEST_WAREHOUSE_SERVER to run this")
    try:
        fabric = Fabric()
    except dqparity.ConfigError:
        pytest.skip("this runs in a Fabric notebook")
    warehouse = Warehouse(fabric)
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {SCHEMA}")
    made = []
    try:
        definitions = _definitions(warehouse, "")
        each = fabric.pipeline(EACH, definitions[EACH])
        made.append(each)
        child = fabric.pipeline(CHILD, definitions[CHILD])
        made.append(child)
        parent = fabric.pipeline(PARENT, _definitions(warehouse, child)[PARENT])
        made.append(parent)
        _run(fabric, each, {"tables": [{"name": name} for name in ("orders", "customers", "t")]})
        _run(fabric, parent, {})
        yield warehouse
    finally:
        for item in reversed(made):
            _delete_item(fabric, item)
        for table in ("orders", "customers", "t", "mapped", "first_orders", "grown"):
            spark.sql(f"DROP TABLE IF EXISTS {SCHEMA}.{table}")
        spark.sql(f"DROP SCHEMA IF EXISTS {SCHEMA}")


def _checks(folder):
    settings = config.load_settings(folder / "dqparity.yml")
    return {table.name: table for table in config.load_checks(folder, settings)}


def _passes(folder, spark):
    result = dqparity.run(folder, results=False, raise_on_fail=False, spark=spark, verbose=False)
    assert result.passed, str(result)


def test_copies_inside_a_loop(loaded, spark, tmp_path):
    report = dqparity.draft_from_pipeline(EACH, tmp_path, spark=spark)

    assert sorted(path.name for path in report.written) == ["customers.yml", "orders.yml", "t.yml"], str(report)
    assert report.skipped == [] and report.fewer_rows == []
    assert report.settings_file == tmp_path / "dqparity.yml"
    checks = _checks(tmp_path)
    assert checks["orders"].source.relation.table == ("dbo", "orders")
    assert checks["orders"].target.relation.table == (SCHEMA, "orders")
    _passes(tmp_path, spark)


def test_a_child_pipeline_and_a_load_in_parts(loaded, spark, tmp_path):
    report = dqparity.draft_from_pipeline(PARENT, tmp_path, spark=spark)

    assert sorted(path.name for path in report.written) == ["first_orders.yml", "grown.yml", "mapped.yml"], str(report)
    checks = _checks(tmp_path)
    grown = checks["grown"].source.relation
    assert grown.table == ("dbo", "orders") and grown.filter is None
    assert checks["first_orders"].source.relation.filter == "order_id <= 500"
    assert dict(checks["mapped"].rename) == {"customer_id": "id", "name": "full_name"}
    assert "loaded in parts" in str(report)
    _passes(tmp_path, spark)


def test_a_schema_of_a_warehouse(loaded, spark, tmp_path):
    settings = {"connections": {"wh": {"server": loaded.server, "database": loaded.name}}}

    report = dqparity.draft("wh", "dbo", SCHEMA, tmp_path, settings, include=["orders", "customers"], spark=spark)

    assert sorted(path.name for path in report.written) == ["customers.yml", "orders.yml"], str(report)
    checks = {table.name: table for table in config.load_checks(tmp_path, config.load_settings(settings))}
    assert checks["orders"].source.relation.table == ("dbo", "orders")
