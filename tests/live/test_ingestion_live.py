"""A shop database of 20 tables loaded into the lakehouse as a notebook load does it, with one mistake of each kind.

The user's way through it: map_tables, correct the map, run with a report, save the map, repair the load and run the
saved file again. Needs a Spark session with a default lakehouse that has schemas, and DQPARITY_TEST_MYSQL or
_POSTGRES (see docs/design.md section 13). The schemas made here are dropped afterwards.
"""

from __future__ import annotations

import json
import os
import re
import time
from collections.abc import Callable
from datetime import date, datetime, timedelta
from decimal import Decimal
from typing import Any
from uuid import uuid4

import pytest

import dqparity
from dqparity.errors import CheckFailed
from dqparity.model import Status

pytestmark = pytest.mark.live

PASSWORD = "LP_INGESTION_PASSWORD"
MOVEMENTS = 200_000

# Column types as (source SQL, Spark), by the letter used in SHOP below.
TYPES = {
    "i": ("int", "int"),
    "s": ("varchar(120)", "string"),
    "x": ("text", "string"),
    "c": ("char(2)", "string"),
    "m": ("decimal(12,2)", "decimal(12,2)"),
    "b": ("boolean", "boolean"),
    "d": ("date", "date"),
    "t": ("timestamp", "timestamp"),  # datetime(6) on MySQL, whose timestamp type converts between zones
}
WORDS = ["Zoë", "Łukasz", "naïve café", "Ærøskøbing", "crème brûlée 🍮", "東京", "rocket 🚀 shop", "plain"]


def _day(number: int) -> date:
    return date(2025, 1, 1) + timedelta(days=number % 500)


def _moment(number: int) -> datetime:
    return datetime(2025, 3, 1, 8, 30) + timedelta(hours=7 * number, seconds=number % 60, microseconds=number * 1013)


def _money(number: int) -> Decimal:
    return Decimal(number * 1234 % 100_000) / 100


def _text(number: int) -> str:
    return f"{WORDS[number % len(WORDS)]} {number}"


def _rows(count: int, row: Callable[[int], tuple[Any, ...]]) -> list[tuple[Any, ...]]:
    return [row(number) for number in range(1, count + 1)]


# table: (columns as "name:type", primary key, rows)
SHOP: dict[str, tuple[str, str, list[tuple[Any, ...]]]] = {
    "regions": ("region_id:i name:s", "region_id", _rows(5, lambda n: (n, _text(n)))),
    "countries": ("code:c name:s region_id:i", "code", _rows(12, lambda n: (f"C{n:X}", _text(n), 1 + n % 5))),
    "customers": (
        "customer_id:i name:s email:s active:b created_at:t country_code:c credit_limit:m",
        "customer_id",
        _rows(
            300,
            lambda n: (
                n,
                _text(n),
                None if n % 7 == 0 else f"c{n}@example.com",
                n % 3 != 0,
                _moment(n),
                f"C{1 + n % 12:X}",
                None if n % 5 == 0 else _money(n),
            ),
        ),
    ),
    "addresses": (
        "address_id:i customer_id:i street:s line2:s postcode:s",
        "address_id",
        _rows(
            300, lambda n: (n, n, f"{n} {WORDS[n % len(WORDS)]} Street", None if n % 4 else "Floor 2", f"{n:05d}")
        ),
    ),
    "categories": ("category_id:i name:s", "category_id", _rows(10, lambda n: (n, _text(n)))),
    "products": (
        "product_id:i sku:s name:s category_id:i price:m discontinued:b",
        "product_id",
        _rows(
            200,
            lambda n: (n, f"SKU-{n:05d}", f"{_text(n)} with a long product name", 1 + n % 10, _money(n), n % 9 == 0),
        ),
    ),
    "suppliers": ("supplier_id:i name:s rating:i", "supplier_id", _rows(25, lambda n: (n, _text(n), 1 + n % 5))),
    "stores": ("store_id:i name:s opened:d", "store_id", _rows(15, lambda n: (n, _text(n), _day(n * 31)))),
    "employees": (
        "employee_id:i name:s store_id:i hired:d salary:m",
        "employee_id",
        _rows(60, lambda n: (n, _text(n), 1 + n % 15, _day(n * 11), _money(n + 900))),
    ),
    "orders": (
        "order_id:i customer_id:i ordered_at:t status:s total:m",
        "order_id",
        _rows(1000, lambda n: (n, 1 + n % 300, _moment(n), ["new", "paid", "sent"][n % 3], _money(n))),
    ),
    "order_lines": (
        "order_id:i line_no:i product_id:i quantity:i price:m",
        "order_id line_no",
        [(order, line, 1 + order * line % 200, line, _money(order + line)) for order in range(1, 1001)
         for line in (1, 2, 3)],
    ),
    "payments": (
        "payment_id:i order_id:i paid_at:t amount:m method:s",
        "payment_id",
        _rows(900, lambda n: (n, n, _moment(n + 1), _money(n), ["card", "cash"][n % 2])),
    ),
    "shipments": (
        "shipment_id:i order_id:i shipped_on:d carrier:s note:x",
        "shipment_id",
        _rows(600, lambda n: (n, n, _day(n), _text(n % 4), None if n % 3 else "Leave at the door 📦\nThank you")),
    ),
    "returns": (
        "return_id:i order_id:i reason:x returned_on:d",
        "return_id",
        _rows(80, lambda n: (n, n * 7, None if n % 6 == 0 else _text(n), _day(n + 40))),
    ),
    "stock": (
        "store_id:i product_id:i quantity:i counted_at:t",
        "store_id product_id",
        [(store, product, store * product % 90, _moment(product)) for store in range(1, 16)
         for product in range(1, 101)],
    ),
    "reviews": (
        "review_id:i product_id:i stars:i body:x created_at:t",
        "review_id",
        _rows(500, lambda n: (n, 1 + n % 200, 1 + n % 5, f"{_text(n)} ⭐", _moment(n))),
    ),
    "coupons": ("code:s discount_pct:m valid_until:d", "code", _rows(20, lambda n: (f"SAVE{n}", _money(n), _day(n)))),
    "page_views": (
        "session_id:s viewed_at:t path:s seconds:i",
        "",
        _rows(2000, lambda n: (f"s{n % 97}", _moment(n), f"/p/{n % 40}", None if n % 8 == 0 else n % 300)),
    ),
    "gift_cards": ("card_id:i balance:m", "card_id", []),
    "stock_movements": (
        "movement_id:i store_id:i product_id:i quantity:i moved_at:t unit_cost:m",
        "movement_id",
        [],  # made by the database itself
    ),
}  # fmt: skip

SUGGESTED = {"categories": "dim_category"}  # found by name, to be confirmed
RENAMED = {"employees": "staff_members"}  # nothing to match by: the user says which it is
NEVER = "coupons"
CHANGED_IN_LOAD = (
    "stock_movements", "shipments", "payments", "orders", "products", "reviews", "addresses", "suppliers"
)  # fmt: skip


def _mistake(table: str, frame: Any) -> Any:
    """What the faulty load does to one table."""
    from pyspark.sql import functions as f

    def changed(column: str, where: str, value: str) -> Any:
        kind = frame.schema[column].dataType
        return frame.withColumn(column, f.when(f.expr(where), f.expr(value)).otherwise(f.col(column)).cast(kind))

    if table == "stock_movements":  # a missing row
        return frame.where("movement_id <> 123456")
    if table == "shipments":  # an extra row
        return frame.unionByName(frame.where("shipment_id = 1").withColumn("shipment_id", f.lit(9001)))
    if table == "payments":  # a duplicated row
        return frame.unionByName(frame.where("payment_id = 7"))
    if table == "orders":  # a changed amount
        return changed("total", "order_id = 5", "total + 1")
    if table == "products":  # text cut off
        return changed("name", "product_id = 3", "substring(name, 1, 12)")
    if table == "reviews":  # a time zone applied that shouldn't have been
        return frame.withColumn("created_at", f.expr("created_at + INTERVAL 330 MINUTES"))
    if table == "addresses":  # NULL turned into empty text
        return frame.withColumn("line2", f.coalesce("line2", f.lit("")))
    if table == "suppliers":  # a column left behind
        return frame.drop("rating")
    return frame


class Source:
    """The shop in a MySQL database or a PostgreSQL schema, and the two ways a notebook reads it."""

    def __init__(self, kind: str, spark: Any) -> None:
        written = os.environ.get(f"DQPARITY_TEST_{kind.upper()}")
        if not written:
            pytest.skip(f"set DQPARITY_TEST_{kind.upper()} to run this")
        self.kind, self.spark = kind, spark
        self.login = json.loads(written)
        # The checks sign in as a reader where there is one.
        reader = os.environ.get(f"DQPARITY_TEST_{kind.upper()}_READER")
        self.reader = json.loads(reader) if reader else self.login
        self.schema = f"lp_ing_{uuid4().hex[:8]}"
        if kind == "mysql":
            driver = pytest.importorskip("pymysql")
            self.connection = driver.connect(**self.login, charset="utf8mb4", autocommit=True)
            self.jdbc_driver = "com.mysql.cj.jdbc.Driver"
        else:
            driver = pytest.importorskip("psycopg")
            named = {**self.login, "dbname": self.login["database"]}
            del named["database"]
            self.connection = driver.connect(**named, autocommit=True)
            self.jdbc_driver = "org.postgresql.Driver"
        try:
            spark._jvm.java.lang.Class.forName(self.jdbc_driver)
            self.jdbc = True
        except Exception:  # Runtime 2.0 has neither driver
            self.jdbc = False

    def execute(self, sql: str, rows: list[tuple[Any, ...]] | None = None) -> list[tuple[Any, ...]]:
        with self.connection.cursor() as cursor:
            if rows is None:
                cursor.execute(sql)
            else:
                cursor.executemany(sql, rows)
            return list(cursor.fetchall()) if cursor.description else []

    def create(self) -> None:
        mysql = self.kind == "mysql"
        self.execute(f"CREATE {'DATABASE' if mysql else 'SCHEMA'} {self.schema}")
        for table, (columns, key, rows) in SHOP.items():
            parts = []
            for column in columns.split():
                name, letter = column.split(":")
                sql = "datetime(6)" if mysql and letter == "t" else TYPES[letter][0]
                parts.append(f"{name} {sql}")
            if key:
                parts.append(f"PRIMARY KEY ({', '.join(key.split())})")
            self.execute(f"CREATE TABLE {self.schema}.{table} ({', '.join(parts)})")
            if rows:
                marks = ", ".join(["%s"] * len(rows[0]))
                self.execute(f"INSERT INTO {self.schema}.{table} VALUES ({marks})", rows)
        big = f"{self.schema}.stock_movements"
        if mysql:
            self.execute(f"SET SESSION cte_max_recursion_depth = {MOVEMENTS + 1}")
            self.execute(
                f"INSERT INTO {big} WITH RECURSIVE g(n) AS "
                f"(SELECT 1 UNION ALL SELECT n + 1 FROM g WHERE n < {MOVEMENTS}) "
                "SELECT n, 1 + n % 15, 1 + n % 200, n % 41 - 20, "
                "TIMESTAMP '2025-01-01 00:00:00' + INTERVAL n * 97 SECOND, (n * 37 % 10000) / 100 FROM g"
            )
            if self.reader != self.login:
                self.execute(f"GRANT SELECT ON {self.schema}.* TO '{self.reader['user']}'@'%'")
        else:
            self.execute(
                f"INSERT INTO {big} SELECT n, 1 + n % 15, 1 + n % 200, n % 41 - 20, "
                "TIMESTAMP '2025-01-01 00:00:00' + n * 97 * INTERVAL '1 second', (n * 37 % 10000) / 100.0 "
                f"FROM generate_series(1, {MOVEMENTS}) AS g(n)"
            )

    def read(self, table: str) -> Any:
        """One table as a DataFrame: over Spark JDBC where the runtime has the driver, else through Python."""
        if self.jdbc:
            login = self.login
            database = self.schema if self.kind == "mysql" else login["database"]
            options = "?useSSL=false&allowPublicKeyRetrieval=true" if self.kind == "mysql" else ""
            word = "mysql" if self.kind == "mysql" else "postgresql"
            return (
                self.spark.read.format("jdbc")
                .option("url", f"jdbc:{word}://{login['host']}:{login['port']}/{database}{options}")
                .option("driver", self.jdbc_driver)
                .option("dbtable", table if self.kind == "mysql" else f"{self.schema}.{table}")
                .option("user", login["user"])
                .option("password", login["password"])
                .load()
            )
        columns = [column.split(":") for column in SHOP[table][0].split()]
        found = self.execute(f"SELECT {', '.join(name for name, _ in columns)} FROM {self.schema}.{table}")
        flags = [index for index, (_, letter) in enumerate(columns) if letter == "b"]
        if flags:
            found = [
                tuple(bool(value) if i in flags and value is not None else value for i, value in enumerate(row))
                for row in found
            ]
        layout = ", ".join(f"{name} {TYPES[letter][1]}" for name, letter in columns)
        return self.spark.createDataFrame(found, layout)

    def drop(self) -> None:
        cascade = "" if self.kind == "mysql" else " CASCADE"
        self.execute(f"DROP {'DATABASE' if self.kind == 'mysql' else 'SCHEMA'} IF EXISTS {self.schema}{cascade}")
        self.connection.close()


@pytest.fixture(scope="module")
def spark():
    pyspark = pytest.importorskip("pyspark.sql")
    session = pyspark.SparkSession.getActiveSession()
    if session is None:
        pytest.skip("no Spark session: run this on the test bench")
    return session


@pytest.fixture(params=["mysql", "postgres"])
def shop(request, spark, monkeypatch):
    source = Source(request.param, spark)
    monkeypatch.setenv(PASSWORD, source.reader["password"])
    lake = f"lp_ing_{request.param}_{uuid4().hex[:8]}"
    try:
        source.create()
        spark.sql(f"CREATE SCHEMA {lake}")
        yield source, lake
    finally:
        spark.sql(f"DROP SCHEMA IF EXISTS {lake} CASCADE")
        source.drop()


def _load(source: Source, lake: str, table: str, broken: bool) -> None:
    target = SUGGESTED.get(table, RENAMED.get(table, table))
    frame = source.read(table)
    if broken:
        frame = _mistake(table, frame)
    frame.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{lake}.{target}")


def _run(checks: Any, spark: Any, report: Any = None) -> tuple[Any, bool]:
    """Run as a user does, where a failed table raises. Returns the result and whether it raised."""
    try:
        return dqparity.run(checks, spark=spark, results=False, report=report, verbose=False), False
    except CheckFailed as error:
        return error.result, True


def _told(table: Any) -> str:
    """Everything a user reads about one table, for a failing assertion."""
    lines = [f"{table.name}: {table.status.value}"]
    lines += [f"  {check.check} {check.status.value}: {check.message}" for check in table.checks]
    lines += [f"  {m.kind} {m.keys} {m.column} {m.reason}" for m in table.mismatches[:3]]
    return "\n".join(lines)


def _kinds(table: Any) -> set[str]:
    return {mismatch.kind for mismatch in table.mismatches}


def _assert_named(found: dict[str, Any]) -> None:
    """Each planted mistake is reported as what it is."""

    def told(name: str) -> str:
        return " | ".join(check.message for check in found[name].checks if check.status is Status.FAIL)

    def row(name: str, kind: str, keys: dict[str, str]) -> None:
        assert _kinds(found[name]) == {kind}, _told(found[name])
        assert [mismatch.keys for mismatch in found[name].mismatches] == [keys], _told(found[name])

    def value(name: str, column: str, reason: str) -> None:
        assert _kinds(found[name]) == {"different"}, _told(found[name])
        assert {mismatch.column for mismatch in found[name].mismatches} == {column}, _told(found[name])
        assert all(re.search(reason, mismatch.reason or "") for mismatch in found[name].mismatches), _told(found[name])

    row("stock_movements", "missing_in_target", {"movement_id": "123456"})
    assert "1 fewer row" in told("stock_movements"), _told(found["stock_movements"])
    row("shipments", "extra_in_target", {"shipment_id": "9001"})
    assert "1 more row" in told("shipments"), _told(found["shipments"])
    row("payments", "duplicate_in_target", {"payment_id": "7"})
    value("orders", "total", r"^1(\.00)? higher in target$")
    value("products", "name", r"^cut off after 12 characters$")
    value("reviews", "created_at", r"^shifted by \+05:30$")
    value("addresses", "line2", r"^NULL in source, empty text in target$")
    assert "rating is missing in target" in told("suppliers"), _told(found["suppliers"])


def test_a_shop_loaded_into_the_lakehouse(shop, spark, tmp_path):
    source, lake = shop
    for table in SHOP:
        if table != NEVER:
            _load(source, lake, table, broken=True)
    reader = source.reader
    settings = {
        "connections": {
            "shop": {
                "type": source.kind,
                "server": reader["host"],
                "port": reader["port"],
                "database": source.schema if source.kind == "mysql" else reader["database"],
                "auth": {"user": reader["user"], "password": {"env": PASSWORD}},
                "encrypt": False,
            }
        }
    }
    schema = {} if source.kind == "mysql" else {"source_schema": source.schema}

    started = time.perf_counter()
    tables = dqparity.map_tables("shop", lake, settings=settings, spark=spark, **schema)
    mapping_seconds = time.perf_counter() - started

    listed = str(tables)
    print(listed)
    assert len(tables) == 20 and set(tables) == set(SHOP)
    states = {
        name: re.search(rf"^{name}\s.*?\s(matched|suggested|unmatched)(?=:| \(|$)", listed, re.M) for name in SHOP
    }
    states = {name: match[1] for name, match in states.items() if match}
    assert {name: state for name, state in states.items() if state != "matched"} == {
        "categories": "suggested",
        "employees": "unmatched",
        "coupons": "unmatched",
    }
    assert len(states) == 20
    assert "staff_members" in listed.split("Fabric tables that no source table uses:")[1]
    assert tables["order_lines"]["keys"] == ["order_id", "line_no"] and "keys" not in tables["page_views"]

    tables["employees"] = f"{lake}.staff_members"
    tables.accept()
    report = tmp_path / "shop.html"
    started = time.perf_counter()
    result, raised = _run(tables, spark, report)
    run_seconds = time.perf_counter() - started
    print(f"TIMING {source.kind} jdbc={source.jdbc} map_tables={mapping_seconds:.1f}s run={run_seconds:.1f}s")

    found = {table.name: table for table in result.tables}
    for table in result.tables:
        if table.status is not Status.PASS:
            print(_told(table))
    assert raised and result.status is Status.FAIL
    assert set(found) == set(SHOP) - {NEVER}
    assert {name for name, table in found.items() if table.status is Status.FAIL} == set(CHANGED_IN_LOAD)
    # A table without rows on either side is a warning, not a pass.
    assert {name for name, table in found.items() if table.status is Status.WARN} == {"gift_cards"}
    assert "0 rows" in _told(found["gift_cards"])
    _assert_named(found)
    missed = [(item.table.strip("`").split(".")[-1], item.side, item.expected) for item in result.not_checked]
    assert missed == [(NEVER, "source", False)] and result.not_checked[0].reason == "no Fabric table"

    html = report.read_text(encoding="utf-8")
    assert "10 of 20 tables match. 8 differ, 1 has a warning, 1 wasn&#x27;t checked." in html
    lines = re.findall(r"<details data-status='(\w+)'[^>]*><summary class='row'>.*?<b>(.*?)</b>", html)
    shown = {name.split(".")[-1].strip("`"): status for status, name in lines}
    assert len(lines) == 19 and shown == {name: table.status.value for name, table in found.items()}, shown
    assert re.search(rf"<h2>Not checked</h2>.*?<td>[^<]*{NEVER}[^<]*</td>", html, re.S)
    for secret in (source.reader["password"], source.login["password"]):
        assert secret not in html

    path = tmp_path / "dq" / "shop.yml"
    tables.save(path)
    assert source.reader["password"] not in path.read_text(encoding="utf-8")
    again, _ = _run(path, spark)
    assert {table.name: table.status for table in again.tables} == {name: t.status for name, t in found.items()}
    assert [(item.table, item.side, item.reason) for item in again.not_checked] == [
        (item.table, item.side, "no Fabric table when the map was saved") for item in result.not_checked
    ]

    # The load is repaired. The saved map is run as it is, then told about the table that was never loaded before.
    for table in (*CHANGED_IN_LOAD, NEVER):
        _load(source, lake, table, broken=False)
    repaired, raised = _run(str(path), spark)
    assert not raised and repaired.passed, [_told(t) for t in repaired.tables if t.status is not Status.PASS]
    assert repaired.status is Status.WARN and len(repaired.tables) == 19  # coupons is still not in the map
    saved = dqparity.load_map(path)
    saved[NEVER] = f"{lake}.{NEVER}"
    saved.save(path)
    complete, raised = _run(path, spark, report)
    assert not raised and len(complete.tables) == 20 and not complete.not_checked
    assert {t.name: t.status for t in complete.tables if t.status is not Status.PASS} == {"gift_cards": Status.WARN}, [
        _told(t) for t in complete.tables if t.status is not Status.PASS
    ]
    assert complete.passed
    html = report.read_text(encoding="utf-8")
    assert html.count("<details data-status=") == 20
    assert "19 of 20 tables match. 1 has a warning." in html
