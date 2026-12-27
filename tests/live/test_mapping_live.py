"""Twenty tables of a real database, mapped to lakehouse tables, corrected, checked and reported.

Needs a Spark session with a default lakehouse that has schemas, and DQPARITY_TEST_MYSQL or _POSTGRES (see
docs/design.md section 13). The schemas made here are dropped afterwards.
"""

from __future__ import annotations

import json
import os
from datetime import date
from decimal import Decimal
from typing import Any
from uuid import uuid4

import pytest

import dqparity
from dqparity.connections import catalogs
from dqparity.errors import ConfigError
from dqparity.model import ConnectionSpec, Status

pytestmark = pytest.mark.live

# Loaded as they are, except: one misses a row, one has a changed value, one was never loaded and two were renamed.
SAME = [
    "customers", "orders", "order_lines", "invoices", "payments", "stores", "regions", "currencies", "countries",
    "categories", "employees", "shipments", "returns", "coupons", "budgets",
]  # fmt: skip
SHORT, CHANGED, NEVER, GUESSED, RENAMED = "carts", "prices", "audit_log", "products", "suppliers"
TABLES = [*SAME, SHORT, CHANGED, NEVER, GUESSED, RENAMED]
PASSWORD = "LP_MAP_PASSWORD"


@pytest.fixture(scope="module")
def spark():
    pyspark = pytest.importorskip("pyspark.sql")
    session = pyspark.SparkSession.getActiveSession()
    if session is None:
        pytest.skip("no Spark session: run this on the test bench")
    return session


@pytest.fixture(params=["MYSQL", "POSTGRES"])
def world(request, spark):
    written = os.environ.get(f"DQPARITY_TEST_{request.param}")
    if not written:
        pytest.skip(f"set DQPARITY_TEST_{request.param} to run this")
    login = json.loads(written)
    kind = request.param.lower()
    os.environ[PASSWORD] = login["password"]
    name = uuid4().hex[:8]
    source, other, lake = f"lp_map_{name}", f"lp_other_{name}", f"lp_map_{kind}_{name}"
    if kind == "mysql":
        driver = pytest.importorskip("pymysql")
        admin = driver.connect(**login, autocommit=True)
    else:
        driver = pytest.importorskip("psycopg")
        named = {**login, "dbname": login["database"]}
        del named["database"]
        admin = driver.connect(**named, autocommit=True)

    def execute(sql: str) -> list[tuple[Any, ...]]:
        cursor = admin.cursor()
        try:
            cursor.execute(sql)
            return list(cursor.fetchall()) if cursor.description else []
        finally:
            cursor.close()

    word = "DATABASE" if kind == "mysql" else "SCHEMA"
    try:
        execute(f"CREATE {word} {source}")
        execute(f"CREATE {word} {other}")
        execute(f"CREATE TABLE {other}.something (id int PRIMARY KEY)")
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {lake}")
        _load(execute, spark, source, lake)
        settings = {
            "connections": {
                "src": {
                    "type": kind,
                    "server": login["host"],
                    "port": login["port"],
                    "database": source if kind == "mysql" else login["database"],
                    "auth": {"user": login["user"], "password": {"env": PASSWORD}},
                    "encrypt": False,
                }
            }
        }
        yield kind, source, lake, settings, execute, login["password"]
    finally:
        cascade = "" if kind == "mysql" else " CASCADE"
        for schema in (source, other):
            execute(f"DROP {word} IF EXISTS {schema}{cascade}")
        spark.sql(f"DROP SCHEMA IF EXISTS {lake} CASCADE")
        admin.close()


def _load(execute, spark, source: str, lake: str) -> None:
    """Make the source tables and copy them to the lakehouse, with the planted errors."""
    rows = [
        (number, f"név {number}", Decimal(number * 7) / 4, date(2026, 1, 1 + number % 28)) for number in range(1, 41)
    ]
    values = ", ".join(f"({number}, '{text}', {amount}, '{day}')" for number, text, amount, day in rows)
    for table in TABLES:
        execute(
            f"CREATE TABLE {source}.{table} (id int PRIMARY KEY, name varchar(40), amount decimal(10,2), made date)"
        )
        execute(f"INSERT INTO {source}.{table} VALUES {values}")
    layout = "id int, name string, amount decimal(10,2), made date"
    loaded = {table: table for table in TABLES if table != NEVER}
    loaded.update({GUESSED: "dim_product", RENAMED: "vendor_master"})
    for table, target in loaded.items():
        data = rows
        if table == SHORT:
            data = rows[:-1]
        if table == CHANGED:
            data = [*rows[:5], (6, rows[5][1], rows[5][2] + 1, rows[5][3]), *rows[6:]]
        spark.createDataFrame(data, layout).coalesce(1).write.saveAsTable(f"{lake}.{target}")
    spark.createDataFrame([(1,)], "id int").write.saveAsTable(f"{lake}.calendar")


def test_twenty_tables(world, spark, tmp_path):
    kind, source, lake, settings, _, password = world
    schema = {} if kind == "mysql" else {"source_schema": source}
    if kind == "postgres":
        with pytest.raises(ConfigError, match=rf"has these schemas: .*{source}.*source_schema="):
            dqparity.map_tables("src", lake, settings=settings, spark=spark)

    tables = dqparity.map_tables("src", lake, settings=settings, spark=spark, **schema)

    assert len(tables) == 20
    states = {entry.name: entry.state for entry in tables._entries}
    assert [name for name in TABLES if states[name] == "matched"] == [*SAME, SHORT, CHANGED]
    assert (states[GUESSED], states[NEVER], states[RENAMED]) == ("suggested", "unmatched", "unmatched")
    assert all(tables[name]["keys"] == ["id"] for name in TABLES)
    print(tables)
    tables[RENAMED] = f"{lake}.vendor_master"
    tables.accept()

    report = tmp_path / "reports" / f"{kind}.html"
    result = dqparity.run(tables, spark=spark, results=False, raise_on_fail=False, report=report)

    found = {table.name: table.status for table in result.tables}
    assert len(found) == 19
    assert {name for name, status in found.items() if status is not Status.PASS} == {SHORT, CHANGED}, [
        (table.name, table.checks[-1].message) for table in result.tables if table.status is not Status.PASS
    ]
    assert [(item.table.split(".")[-1], item.expected) for item in result.not_checked] == [
        (NEVER, False),
        ("`calendar`" if "`" in result.not_checked[-1].table else "calendar", True),
    ]
    html = report.read_text(encoding="utf-8")
    assert "17 of 20 tables match. 2 differ, 1 wasn&#x27;t checked." in html
    assert password not in html
    if os.environ.get("LP_MAP_KEEP_REPORT"):
        print(f"__report_{kind}__{html}__end__")

    path = tmp_path / "dq" / "map.yml"
    tables.save(path)
    assert password not in path.read_text(encoding="utf-8")
    again = dqparity.run(str(path), spark=spark, results=False, raise_on_fail=False, verbose=False)
    assert {table.name: table.status for table in again.tables} == found
    assert again.status is Status.FAIL
    assert [(item.table, item.side, item.expected) for item in again.not_checked] == [
        (item.table, item.side, item.expected) for item in result.not_checked
    ]
    assert again.not_checked[0].reason == "no Fabric table when the map was saved"


def test_the_redshift_catalog_query_runs_on_postgresql(world):
    """Redshift isn't available. PostgreSQL has the same catalogs, so this checks the query's form and keys."""
    kind, source, _, _, execute, _ = world
    if kind != "postgres":
        pytest.skip("PostgreSQL only")
    execute(f"CREATE TABLE {source}.two (b int, a int, c int, PRIMARY KEY (a, b))")
    spec = ConnectionSpec("r", type=None, fabric_type="AmazonRedshift")

    found = catalogs.tables(spec, source, None, read=lambda connection, sql, label, spark: execute(sql))

    assert found["two"] == ["a", "b"] and found["orders"] == ["id"] and len(found) == 21
    assert source in catalogs.schemas(spec, None, read=lambda connection, sql, label, spark: execute(sql))
