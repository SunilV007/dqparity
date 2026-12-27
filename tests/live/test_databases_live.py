"""The test that decides whether a database counts as supported: the whole of `dqparity.run` against real tables.

The data goes into the database through its driver and comes back from it into Spark, typed as a Fabric Copy stores it.
Every error from tests/planted.py is planted in that copy, each in a table of its own, and one run checks them all.

Each database is skipped unless its DQPARITY_TEST_... variable is set (see docs/design.md section 13), and everything
is skipped without a Spark session. Each database is read twice: with the package's own client, and with a new
connection for each query, with the server's default settings, which is how a Fabric pipeline reads.
"""

from __future__ import annotations

import json
import os
import struct
import time
from collections.abc import Iterator
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from typing import Any
from uuid import uuid4

import planted
import pytest

import dqparity
import dqparity.connections
from dqparity.connections.base import failure
from dqparity.errors import ConfigError

pytestmark = pytest.mark.live

DATABASES = ("POSTGRES", "POSTGRES_OLD", "MYSQL", "MYSQL_OLD", "MYSQL_57", "MARIADB", "SQLSERVER")
MODES = ("direct", "per_query")  # per_query: as a Fabric pipeline reads
BIG = 300_000
_ACCESS_TOKEN = 1256


@pytest.fixture(scope="session")
def spark():
    """The notebook's session, which the test bench supplies, or any session that is already there."""
    pyspark = pytest.importorskip("pyspark.sql")
    session = pyspark.SparkSession.getActiveSession()
    if session is None:
        pytest.skip("no Spark session: run this on the test bench")
    return session


# The databases


class Source:
    """One database: a schema of our own in it, and the connection settings that reach it."""

    def __init__(self, name: str) -> None:
        self.name = name
        self.schema = f"lp_e2e_{uuid4().hex[:8]}"
        self.password_variable = f"LP_E2E_PASSWORD_{name}"
        if name == "SQLSERVER":
            self.engine = "sqlserver"
            needed = ("DQPARITY_TEST_SERVER", "DQPARITY_TEST_DATABASE", "DQPARITY_TEST_TOKEN")
            if not all(os.environ.get(variable) for variable in needed):
                pytest.skip(f"set {', '.join(needed)} to run this")
            pytest.importorskip("pyodbc")
            self.server, self.database = os.environ[needed[0]], os.environ[needed[1]]
        else:
            written = os.environ.get(f"DQPARITY_TEST_{name}")
            if not written:
                pytest.skip(f"set DQPARITY_TEST_{name} to run this")
            self.engine = "postgres" if name.startswith("POSTGRES") else "mysql"
            if name == "MARIADB":
                self.engine = "mariadb"
            settings = json.loads(written)
            self.server, self.port = settings["host"], settings["port"]
            self.database, self.user = settings["database"], settings["user"]
            os.environ[self.password_variable] = settings["password"]
            pytest.importorskip("psycopg" if self.engine == "postgres" else "pymysql")
        self._admin: Any = None

    def settings(self, name: str = "src", password_variable: str | None = None) -> dict[str, Any]:
        if self.engine == "sqlserver":
            auth = {"access_token": {"env": password_variable or "DQPARITY_TEST_TOKEN"}}
            return {name: {"server": self.server, "database": self.database, "auth": auth}}
        return {
            name: {
                "type": "postgres" if self.engine == "postgres" else "mysql",
                "server": self.server,
                "port": self.port,
                # MySQL's schemas are its databases.
                "database": self.schema if self.engine in ("mysql", "mariadb") else self.database,
                "auth": {"user": self.user, "password": {"env": password_variable or self.password_variable}},
                "encrypt": False,  # the bench's servers have no certificate
            }
        }

    def connect(self) -> Any:
        """A connection with the server's default settings."""
        if self.engine == "sqlserver":
            return _odbc(self.server, self.database, os.environ["DQPARITY_TEST_TOKEN"])
        password = os.environ[self.password_variable]
        if self.engine == "postgres":
            import psycopg

            return psycopg.connect(
                host=self.server, port=self.port, dbname=self.database, user=self.user, password=password,
                autocommit=True,
            )  # fmt: skip
        import pymysql

        return pymysql.connect(
            host=self.server, port=self.port, user=self.user, password=password, charset="utf8mb4", autocommit=True
        )

    def execute(self, sql: str, values: tuple[Any, ...] = ()) -> None:
        cursor = self._admin_connection().cursor()
        try:
            cursor.execute(sql, *([values] if values else []))
        finally:
            cursor.close()

    def query(self, sql: str) -> list[tuple[Any, ...]]:
        cursor = self._admin_connection().cursor()
        try:
            cursor.execute(sql)
            return [tuple(row) for row in cursor.fetchall()]
        finally:
            cursor.close()

    def _admin_connection(self) -> Any:
        if self._admin is None:
            self._admin = self.connect()
            if self.engine == "postgres":
                self._admin.execute("SET TimeZone = 'UTC'")
            elif self.engine != "sqlserver":
                with self._admin.cursor() as cursor:
                    cursor.execute("SET time_zone = '+00:00'")
        return self._admin

    def quote(self, name: str) -> str:
        if self.engine == "postgres":
            return f'"{name}"'
        return f"[{name}]" if self.engine == "sqlserver" else f"`{name}`"

    def table(self, name: str) -> str:
        return f"{self.schema}.{name}"

    def create_schema(self) -> None:
        kind = "DATABASE" if self.engine in ("mysql", "mariadb") else "SCHEMA"
        suffix = " CHARACTER SET utf8mb4" if kind == "DATABASE" else ""
        self.execute(f"CREATE {kind} {self.schema}{suffix}")

    def drop_schema(self) -> None:
        if self.engine == "postgres":
            self.execute(f"DROP SCHEMA {self.schema} CASCADE")
        elif self.engine == "sqlserver":
            for (table,) in self.query(f"SELECT name FROM sys.tables WHERE schema_id = SCHEMA_ID('{self.schema}')"):
                self.execute(f"DROP TABLE {self.schema}.[{table}]")
            self.execute(f"DROP SCHEMA {self.schema}")
        else:
            self.execute(f"DROP DATABASE {self.schema}")
        self._admin.close()
        self._admin = None

    def settle(self, table: str) -> None:
        """Wait until a Fabric SQL database has started to mirror a new table.

        That changes the table about half a minute after it is made, and a snapshot that began before can't read it
        any more (error 3961). A database that doesn't mirror is not waited for.
        """
        if self.engine != "sqlserver" or not self.query(
            "SELECT 1 FROM sys.databases WHERE name = DB_NAME() AND is_change_feed_enabled = 1"
        ):
            return
        replicated = f"SELECT is_replicated FROM sys.tables WHERE object_id = OBJECT_ID('{self.table(table)}')"
        deadline = time.monotonic() + 120
        while not self.query(replicated)[0][0] and time.monotonic() < deadline:
            time.sleep(2)

    def insert(self, table: str, cols: list[planted.Col], rows: list[list[Any]]) -> None:
        names = ["id", "grp", *(column.name for column in cols)]
        listed = ", ".join(self.quote(name) for name in names)
        if self.engine != "sqlserver":
            marks = ", ".join(["%s"] * len(names))
            with self._admin_connection().cursor() as cursor:
                cursor.executemany(f"INSERT INTO {self.table(table)} ({listed}) VALUES ({marks})", rows)
            return
        # One statement with all rows as JSON: a round trip for each row would take minutes.
        ddl = ["int", "int", *(column.ddl for column in cols)]
        read = ", ".join(f"c{i} nvarchar(max) '$[{i}]'" for i in range(len(names)))
        converted = ", ".join(
            f"CONVERT({kind}, c{i}, 2)" if kind.startswith(("varbinary", "binary")) else f"c{i}"
            for i, kind in enumerate(ddl)
        )
        text = json.dumps([[v.hex() if isinstance(v, bytes) else v for v in row] for row in rows], default=str)
        self.execute(
            f"INSERT INTO {self.table(table)} ({listed}) SELECT {converted} FROM OPENJSON(?) WITH ({read})", (text,)
        )


def _odbc(server: str, database: str, token: str) -> Any:
    import pyodbc

    encoded = token.encode("utf-16-le")
    return pyodbc.connect(
        f"Driver={{ODBC Driver 18 for SQL Server}};Server={{{server}}};Database={{{database}}};Encrypt=yes",
        attrs_before={_ACCESS_TOKEN: struct.pack(f"<I{len(encoded)}s", len(encoded), encoded)},
        autocommit=True,
        timeout=90,
    )


@pytest.fixture(scope="module", params=DATABASES)
def source(request) -> Iterator[Source]:
    database = Source(request.param)
    database.create_schema()
    yield database
    database.drop_schema()


# A new connection for each query, as a Fabric pipeline reads


class PerQuery:
    """A SqlClient that opens a new connection with the server's default settings for every query."""

    opened = 0

    def __init__(self, spec: Any) -> None:
        self._spec = spec

    def _connect(self) -> Any:
        spec = self._spec
        if spec.type == "sqlserver":
            return _odbc(spec.server, spec.database, os.environ[spec.auth["access_token"]["env"]])
        login = (spec.auth["user"], os.environ[spec.auth["password"]["env"]])
        if spec.type == "postgres":
            import psycopg

            return psycopg.connect(
                host=spec.server, port=spec.port, dbname=spec.database, user=login[0], password=login[1],
                autocommit=True,
            )  # fmt: skip
        import pymysql

        return pymysql.connect(
            host=spec.server, port=spec.port, database=spec.database, user=login[0], password=login[1],
            charset="utf8mb4",
        )  # fmt: skip

    def rows(self, sql: str) -> list[tuple[Any, ...]]:
        PerQuery.opened += 1
        try:
            connection = self._connect()
            try:
                cursor = connection.cursor()
                cursor.execute(sql)
                # A pipeline hands over JSON, in which every number that isn't whole is read as a Decimal.
                return [
                    tuple(Decimal(repr(value)) if isinstance(value, float) else value for value in row)
                    for row in cursor.fetchall()
                ]
            finally:
                connection.close()
        except Exception as error:
            known = dqparity.connections.side_class(self._spec).known
            raise failure(self._spec.name, error, known) from None

    def describe_query(self, sql: str) -> list[tuple[str, str, bool]]:
        raise ConfigError(
            f"{self._spec.name}: the columns of a query can't be read this way. "
            "Create a view for the query and check the view, or use table and filter."
        )

    def close(self) -> None:
        """Nothing is held open."""


def _use(patch: pytest.MonkeyPatch, mode: str) -> None:
    if mode == "per_query":
        patch.setattr(dqparity.connections, "open_client", lambda spec, spark=None: PerQuery(spec))


# The Spark copy


class Views:
    """Temp views with random names, dropped at the end."""

    def __init__(self, spark: Any) -> None:
        self._spark = spark
        self._names: list[str] = []

    def __call__(self, frame: Any) -> str:
        name = f"lp_{uuid4().hex}"
        frame.createOrReplaceTempView(name)
        self._names.append(name)
        return name

    def drop(self) -> None:
        for name in self._names:
            self._spark.catalog.dropTempView(name)


def _value(value: Any, kind: str) -> Any:
    """A driver's value as the type of the Spark column takes it."""
    if value is None:
        return None
    if kind == "boolean":
        return bool(value)
    if kind == "timestamp":
        moment = datetime.fromisoformat(value) if isinstance(value, str) else value
        # A clock reading is loaded as the moment that reads the same in UTC.
        return moment.replace(tzinfo=UTC) if moment.tzinfo is None else moment.astimezone(UTC)
    if kind == "date":
        return date.fromisoformat(value) if isinstance(value, str) else value
    if kind == "string":
        return str(value)
    if kind == "binary":
        return bytearray(value)
    if kind in ("float", "double"):
        return float(value)
    if kind.startswith("decimal"):
        return value if isinstance(value, Decimal) else Decimal(str(value))
    return int(value)


def copy_of(spark: Any, source: Source, table: str, cols: list[planted.Col]) -> Any:
    """What a load would have stored: every row, read back through the driver."""
    listed = ", ".join(["id", "grp", *(column.read.format(c=source.quote(column.name)) for column in cols)])
    kinds = ["int", "int", *(column.spark for column in cols)]
    rows = [
        tuple(_value(value, kind) for value, kind in zip(row, kinds, strict=True))
        for row in source.query(f"SELECT {listed} FROM {source.table(table)} ORDER BY id")
    ]
    names = ["id", "grp", *(column.name for column in cols)]
    schema = ", ".join(f"`{name}` {kind}" for name, kind in zip(names, kinds, strict=True))
    frame = spark.createDataFrame(rows, schema).coalesce(2).cache()
    assert frame.count() == len(rows)
    return frame


@pytest.fixture(scope="module")
def wide(source, spark):
    cols = planted.columns(source.engine)
    if source.engine == "postgres":
        source.execute(f"CREATE TYPE {source.schema}.state AS ENUM ('new', 'paid', 'sent', 'Zoë')")
    defined = [f"{source.quote(c.name)} {c.ddl.format(schema=source.schema)} NULL" for c in cols]
    source.execute(f"CREATE TABLE {source.table('wide')} (id int PRIMARY KEY, grp int NOT NULL, {', '.join(defined)})")
    source.insert("wide", cols, planted.rows(cols))
    source.execute(f"CREATE TABLE {source.table('empty')} (id int PRIMARY KEY, name varchar(10))")
    frame = copy_of(spark, source, "wide", cols)
    source.settle("wide")
    source.settle("empty")
    yield frame
    frame.unpersist()


# What has to be reported


def _text(table: Any) -> str:
    """Everything a table result says."""
    said = [check.message for check in table.checks]
    said += [f"{m.column} {m.message}" for check in table.checks for m in check.measures]
    said += [f"{m.column} {m.reason}" for m in table.mismatches]
    return " ".join(said)


def _summary(table: Any) -> str:
    checks = "; ".join(f"{c.check}={c.status.value}: {c.message[:300]}" for c in reversed(table.checks))
    found = [(m.kind, m.keys, m.column, m.source_value, m.target_value, m.reason) for m in table.mismatches[:4]]
    return f"{table.status.value} | {checks} | {found}"


def _found(table: Any) -> list[tuple[str, int, str | None, str | None]]:
    return sorted(
        ((m.kind, int(m.keys["id"]), m.column, m.reason) for m in table.mismatches if "id" in m.keys), key=repr
    )


def is_clean(table: Any) -> list[str]:
    problems = []
    if table.status.value != "pass":
        problems.append("should pass")
    if table.mismatches:
        problems.append("reports differences in clean data")
    if table.not_compared:
        problems.append(f"leaves columns out: {table.not_compared}")
    if [c.check for c in table.checks] != ["schema", "row_count", "duplicates", "totals", "rows"]:
        problems.append("didn't run every check")
    return problems


def is_found(expect: planted.Expect):
    def check(table: Any) -> list[str]:
        statuses = {c.check: c.status.value for c in table.checks}
        wanted = {"rows": "fail", **expect.checks}
        problems = [f"{k} is {statuses.get(k)}, not {s}" for k, s in wanted.items() if statuses.get(k) != s]
        if table.status.value != "fail":
            problems.append("the table should fail")
        if expect.mismatches:
            expected = sorted(expect.mismatches, key=repr)
            if _found(table) != expected or len(table.mismatches) != len(expected):
                problems.append(f"expected exactly {expected}, got {_found(table)[:5]}")
        problems += [f"doesn't say {text!r}" for text in expect.says if text not in _text(table)]
        return problems

    return check


def errors_with(*words: str):
    def check(table: Any) -> list[str]:
        problems = [] if table.status.value == "error" else ["should be an error"]
        return problems + [f"doesn't say {word!r}" for word in words if word.lower() not in _text(table).lower()]

    return check


def refused(table: Any) -> list[str]:
    """Each database says in its own words that the sign-in was refused."""
    words = "Login failed" if "Login failed" in _text(table) else "refused the sign-in"
    return errors_with(words)(table)


def narrowed(table: Any) -> list[str]:
    """A column that lost decimals: every difference is in it, and is named as rounding or as lost."""
    wrong = {(m.column, m.reason) for m in table.mismatches} - {
        ("rate", "rounded to 4 decimals"),
        ("rate", "NULL in target"),
    }
    return [f"unexpected differences {wrong}"] if wrong or not table.mismatches else []


def _cases(source: Source, frame: Any, views: Views) -> dict[str, tuple[dict[str, Any], Any]]:
    """Table name -> (check file, what must hold for its result)."""
    wide = {"connection": "src", "table": source.table("wide")}
    cases: dict[str, tuple[dict[str, Any], Any]] = {}

    def add(name: str, target: Any, check: Any, **extra: Any) -> None:
        spec = {"name": name, "source": wide, "target": {"table": views(target)}, "keys": ["id"], "recheck": False}
        cases[name] = ({**spec, **extra}, check)

    add("clean", frame, is_clean)
    add("clean_two_keys", frame, is_clean, keys=["grp", "id"])
    for plant in planted.plants(source.engine):
        add(plant.name, plant.change(frame), is_found(plant.expect))
    both = cases["column_too_narrow"]
    cases["column_too_narrow"] = (both[0], lambda t: both[1](t) + narrowed(t))

    plant = {p.name: p for p in planted.plants(source.engine)}
    amount = plant["amount_cent"].change(frame)

    def two_keys(table: Any) -> list[str]:
        got = [(m.kind, m.keys) for m in table.mismatches]
        wanted = [("missing_in_target", {"grp": str(1001 % planted.GROUPS), "id": "1001"})]
        return [] if got == wanted and table.status.value == "fail" else [f"expected {wanted}, got {got[:3]}"]

    add("missing_row_two_keys", plant["missing_row"].change(frame), two_keys, keys=["grp", "id"])

    # Without keys the rows check only runs when it is asked for.
    every = ["schema", "row_count", "duplicates", "totals", "rows"]
    add("no_keys_clean", frame, is_clean, keys=[], checks=every)

    def without_keys(table: Any) -> list[str]:
        got = sorted(m.kind for m in table.mismatches)
        problems = [] if got == ["extra_in_target", "missing_in_target"] else [f"expected one of each, got {got}"]
        problems += [] if all(list(m.keys) == ["key_hash"] for m in table.mismatches) else ["keys without keys"]
        return problems if table.status.value == "fail" else [*problems, "should fail"]

    add("no_keys_amount", amount, without_keys, keys=[], checks=every)

    def masked(table: Any) -> list[str]:
        got = [(m.source_value, m.target_value) for m in table.mismatches]
        return [] if got == [("number", "number")] else [f"values not hidden: {got}"]

    add("values_hidden", amount, masked)
    value = next(c for c in planted.columns(source.engine) if c.name == "amount").value(1004)

    def shown(table: Any) -> list[str]:
        got = [(Decimal(m.source_value), Decimal(m.target_value)) for m in table.mismatches]
        wanted = [(value, value + Decimal("0.01"))]
        return [] if got == wanted else [f"expected {wanted}, got {got}"]

    add("values_shown", amount, shown, show_values=True)

    renamed = frame.withColumnRenamed("amount", "amt").withColumnRenamed("name", "full_name")
    add("renamed", renamed, is_clean, columns={"rename": {"amount": "amt", "name": "full_name"}})

    def ignored(table: Any) -> list[str]:
        ok = table.status.value == "pass" and not table.mismatches
        return [] if ok else ["should pass, the changed column is ignored"]

    add("ignored", plant["text_cut"].change(frame), ignored, columns={"ignore": ["name"]})

    # Row 1004 is in group 3, row 1002 in group 1.
    group = {"filter": "grp = 1"}

    def filtered_clean(table: Any) -> list[str]:
        ok = table.status.value == "pass" and not table.mismatches and "rows match" in _text(table)
        return [] if ok else ["should pass, the change is outside the filter"]

    add("filtered_out", amount, filtered_clean, source={**wide, **group})
    cases["filtered_out"][0]["target"] |= group
    inside = planted.one_value("inside", "amount", 1002, "amount + 0.01", "0.01 higher in target", "fail")
    add("filtered_in", inside.change(frame), is_found(inside.expect), source={**wide, **group})
    cases["filtered_in"][0]["target"] |= group

    select = "SELECT id, amount, name FROM {} WHERE id <= 1100"
    queried = {"connection": "src", "query": select.format(source.table("wide"))}

    def queried_clean(table: Any) -> list[str]:
        ok = table.status.value == "pass" and not table.mismatches
        return [] if ok else ["should pass"]

    for name, target, check in (
        ("query_clean", frame, queried_clean),
        ("query_amount", amount, is_found(plant["amount_cent"].expect)),
    ):
        spec = {"name": name, "source": queried, "target": {"query": select.format(views(target))}, "keys": ["id"]}
        cases[name] = ({**spec, "recheck": False}, check)

    def both_empty(table: Any) -> list[str]:
        ok = table.status.value == "warn" and "0 rows" in _text(table) and not table.mismatches
        return [] if ok else ["should warn that both sides have 0 rows"]

    empty = frame.selectExpr("id", "name").limit(0)
    add("empty", empty, both_empty, source={"connection": "src", "table": source.table("empty")})
    add("no_such_table", frame, errors_with("wasn't found"), source={"connection": "src", "table": source.table("nil")})
    add("wrong_password", frame, refused, source={**wide, "connection": "locked"})
    return cases


@pytest.fixture(scope="module", params=MODES)
def outcome(request, source, wide, spark):
    """One run over every case of one database."""
    mode = request.param
    views = Views(spark)
    cases = _cases(source, wide, views)
    if mode == "per_query" and source.engine != "sqlserver":
        # A pipeline can't say what columns a query returns, so the answer is to use a view.
        for name in ("query_clean", "query_amount"):
            cases[name] = (cases[name][0], errors_with("view"))
    wrong = f"{source.password_variable}_WRONG"
    os.environ[wrong] = "not-the-password"
    settings = {"connections": {**source.settings(), **source.settings("locked", wrong)}}
    with pytest.MonkeyPatch.context() as patch:
        _use(patch, mode)
        before = PerQuery.opened
        started = time.monotonic()
        result = dqparity.run(
            [spec for spec, _ in cases.values()],
            settings,
            spark=spark,
            results=False,
            raise_on_fail=False,
            verbose=False,
        )
        seconds = time.monotonic() - started
        if mode == "per_query":
            assert PerQuery.opened > before, "the per-query client wasn't used"
    views.drop()
    print(f"{source.name} {mode}: {len(cases)} tables of {planted.ROWS} rows in {seconds:.0f} s")
    return cases, {table.name: table for table in result.tables}


def test_every_case(source, outcome):
    cases, tables = outcome
    problems = []
    for name, (_, check) in cases.items():
        try:
            found = check(tables[name])
        except Exception as error:
            found = [f"{type(error).__name__}: {error}"]
        if found:
            problems.append(f"{name}: {'; '.join(found)}\n      {_summary(tables[name])[:900]}")
    assert not problems, f"{len(problems)} of {len(cases)} cases:\n" + "\n".join(problems)


# The cut-off


def _zoned(patch: pytest.MonkeyPatch, source: Source) -> None:
    """Give every new session a time zone that isn't UTC, as a server that runs in it would."""
    if source.engine == "postgres":
        import psycopg

        connect = psycopg.connect
        patch.setattr(psycopg, "connect", lambda *a, **k: connect(*a, **k, options="-c TimeZone=Asia/Kolkata"))
    elif source.engine != "sqlserver":  # a Fabric SQL database is always in UTC
        import pymysql

        connect = pymysql.connect
        patch.setattr(pymysql, "connect", lambda *a, **k: connect(*a, **k, init_command="SET time_zone = '+05:30'"))


@pytest.mark.parametrize("mode", MODES)
def test_cutoff(source, spark, mode):
    offset = timedelta() if source.engine == "sqlserver" else timedelta(hours=5, minutes=30)
    kinds = {
        "postgres": ("timestamp(6)", "timestamptz"),
        "sqlserver": ("datetime2(6)", "datetimeoffset(6)"),
    }.get(source.engine, ("datetime(6)", "timestamp(6)"))
    table = f"moving_{mode}"
    now = datetime.now(UTC).replace(tzinfo=None, microsecond=0)
    zone = "" if source.engine in ("mysql", "mariadb") else "+00:00"

    def stamps(moment: datetime) -> tuple[str, str]:
        local = (moment + offset).isoformat(" ")
        return local, moment.isoformat(" ") + zone, local

    source.execute(
        f"CREATE TABLE {source.table(table)} (id int PRIMARY KEY, grp int, amount decimal(18,2), "
        f"updated {kinds[0]} NULL, changed {kinds[1]} NULL, stamped varchar(30) NULL)"
    )
    cols = [
        planted.Col("amount", "decimal(18,2)", "decimal(18,2)", lambda i: None),
        planted.Col(
            "updated",
            kinds[0],
            "timestamp",
            lambda i: None,
            "CONVERT(varchar(26), {c}, 121)" if source.engine == "sqlserver" else "{c}",
        ),
        planted.Col(
            "changed",
            kinds[1],
            "timestamp",
            lambda i: None,
            "CONVERT(varchar(26), CAST(SWITCHOFFSET({c}, '+00:00') AS datetime2(6)), 121)"
            if source.engine == "sqlserver"
            else "{c}",
        ),
        planted.Col("stamped", "varchar(30)", "string", lambda i: None),
    ]
    old = stamps(now - timedelta(hours=2))
    source.insert(table, cols, [[i, 0, Decimal(i), *old] for i in range(1, 201)])
    loaded = copy_of(spark, source, table, cols)
    # After the load, and after the cut-off: 20 rows change and 50 are new.
    recent = stamps(now - timedelta(minutes=20))
    source.execute(
        f"UPDATE {source.table(table)} SET amount = amount + 5, updated = '{recent[0]}', changed = '{recent[1]}', "
        f"stamped = '{recent[2]}' WHERE id <= 20"
    )
    source.insert(table, cols, [[i, 0, Decimal(i), *recent] for i in range(201, 251)])
    wrong = _at_amount(loaded, 100)
    source.settle(table)

    views = Views(spark)
    at = (now - timedelta(hours=1) + offset).isoformat()
    specs, expected = [], {}
    # "stamped" holds the local time as text.
    for column in ("updated", "changed", "stamped"):
        for cut, setting in (("lag", {"lag": "1h"}), ("at", {"at": at})):
            for case, frame in (("clean", loaded), ("one_error", wrong)):
                name = f"{column}_{cut}_{case}"
                expected[name] = case
                specs.append(
                    {"name": name, "source": {"connection": "src", "table": source.table(table)},
                     "target": {"table": views(frame)}, "keys": ["id"], "recheck": False,
                     "cutoff": {"column": column, **setting}}
                )  # fmt: skip
    with pytest.MonkeyPatch.context() as patch:
        _zoned(patch, source)
        _use(patch, mode)
        result = dqparity.run(
            specs, {"connections": source.settings()}, spark=spark, results=False, raise_on_fail=False, verbose=False
        )
    views.drop()
    problems = []
    for found in result.tables:
        if expected[found.name] == "clean":
            ok = found.status.value == "pass" and not found.mismatches and found.cutoff
        else:
            ok = found.status.value == "fail" and _found(found) == [
                ("different", 100, "amount", "1.00 higher in target")
            ]
        if not ok:
            problems.append(f"{found.name} (cut-off {found.cutoff}): {_summary(found)[:700]}")
    assert not problems, "\n".join(problems)


def _at_amount(frame: Any, row: int) -> Any:
    return planted.one_value("error", "amount", row, "amount + 1", "").change(frame)


# A larger table


def _fill_big(source: Source) -> None:
    table = source.table("big")
    stamp = "datetime2(0)" if source.engine == "sqlserver" else "timestamp(0)"
    if source.engine in ("mysql", "mariadb"):
        stamp = "datetime"
    source.execute(
        f"CREATE TABLE {table} (id int PRIMARY KEY, amount decimal(18,2), name varchar(40), day date, stamp {stamp})"
    )
    if source.engine == "postgres":
        source.execute(
            f"INSERT INTO {table} SELECT i, (i % 1000) + (i % 100) / 100.0, 'item ' || i, DATE '2000-01-01' + i % 5000,"
            f" TIMESTAMP '2020-01-01' + i * INTERVAL '1 second' FROM generate_series(1, {BIG}) AS i"
        )
        return
    digits = " UNION ALL ".join(f"SELECT {d} AS d" for d in range(10))
    number = " + ".join(f"{10**k} * t{k}.d" for k in range(6))
    joined = " CROSS JOIN ".join(f"({digits}) AS t{k}" for k in range(6))
    numbers = f"(SELECT 1 + {number} AS i FROM {joined}) AS n WHERE i <= {BIG}"
    if source.engine == "sqlserver":
        day = "DATEADD(day, i % 5000, CAST('2000-01-01' AS date))"
        stamped = "DATEADD(second, i, CAST('2020-01-01' AS datetime2(0)))"
    else:
        day = "DATE_ADD('2000-01-01', INTERVAL i % 5000 DAY)"
        stamped = "DATE_ADD(CAST('2020-01-01' AS DATETIME), INTERVAL i SECOND)"
    source.execute(
        f"INSERT INTO {table} SELECT i, (i % 1000) + (i % 100) / 100.0, CONCAT('item ', i), {day}, {stamped} "
        f"FROM {numbers}"
    )


def test_one_change_in_a_large_table(source, spark):
    _fill_big(source)
    source.settle("big")
    frame = spark.range(1, BIG + 1).selectExpr(
        "CAST(id AS int) AS id",
        "CAST(CAST((id % 1000) * 100 + id % 100 AS decimal(18,0)) / 100 + IF(id = 123456, 0.01, 0)"
        " AS decimal(18,2)) AS amount",
        "concat('item ', id) AS name",
        "date_add(DATE'2000-01-01', CAST(id % 5000 AS int)) AS day",
        "timestamp_seconds(1577836800 + id) AS stamp",
    )
    views = Views(spark)
    spec = {"name": "big", "source": {"connection": "src", "table": source.table("big")},
            "target": {"table": views(frame)}, "keys": ["id"], "recheck": False}  # fmt: skip
    seconds = {}
    for mode in MODES:
        with pytest.MonkeyPatch.context() as patch:
            _use(patch, mode)
            table = dqparity.run(
                [spec],
                {"connections": source.settings()},
                spark=spark,
                results=False,
                raise_on_fail=False,
                verbose=False,
            ).tables[0]
        seconds[mode] = (table.finished_at - table.started_at).total_seconds()
        assert _found(table) == [("different", 123_456, "amount", "0.01 higher in target")], _summary(table)
        assert len(table.mismatches) == 1 and table.status.value == "fail"
    views.drop()
    print(
        f"{source.name}: one change in {BIG:,} rows found in " + ", ".join(f"{m} {s:.0f} s" for m, s in seconds.items())
    )


# Values that can't be loaded unchanged


def _odd_values(source: Source) -> tuple[list[planted.Col], str, set[tuple[int, str]]]:
    """Columns, rows as SQL, and the (id, column) pairs that a load can't keep."""
    if source.engine == "postgres":
        cols = [
            planted.Col("n", "numeric(10,2)", "decimal(10,2)", lambda i: None, "NULLIF({c}, 'NaN')"),
            planted.Col(
                "free",
                "numeric",
                "decimal(38,6)",
                lambda i: None,
                "CASE WHEN {c}::text IN ('NaN', 'Infinity', '-Infinity') THEN NULL ELSE {c} END",
            ),
            planted.Col("d", "date", "date", lambda i: None, "CASE WHEN isfinite({c}) THEN {c} END"),
            planted.Col("ts", "timestamp", "timestamp", lambda i: None, "CASE WHEN isfinite({c}) THEN {c} END"),
            planted.Col("tz", "timestamptz", "timestamp", lambda i: None, "CASE WHEN isfinite({c}) THEN {c} END"),
            planted.Col("f", "double precision", "double", lambda i: None),
        ]
        rows = (
            "(1, 0, 1.5, 1.5, '2024-01-01', '2024-01-01', '2024-01-01Z', 1.5), "
            "(2, 0, 'NaN', 'NaN', 'infinity', 'infinity', 'infinity', 'NaN'), "
            "(3, 0, 2.5, 2.5, '-infinity', '-infinity', '-infinity', 'Infinity'), "
            "(4, 0, 3.5, 3.5, '2024-01-02', '2024-01-02', '2024-01-02Z', '-Infinity')"
        )
        lost = {(2, "n"), (2, "free"), *((i, c) for i in (2, 3) for c in ("d", "ts", "tz"))}
        return cols, rows, lost
    cols = [
        planted.Col("d", "date", "date", lambda i: None, "IF(DAYOFMONTH({c}) = 0 OR MONTH({c}) = 0, NULL, {c})"),
        planted.Col(
            "dt", "datetime", "timestamp", lambda i: None, "IF(DAYOFMONTH({c}) = 0 OR MONTH({c}) = 0, NULL, {c})"
        ),
        planted.Col("big", "bigint unsigned", "bigint", lambda i: None, "IF({c} > 9223372036854775807, NULL, {c})"),
    ]
    rows = (
        "(1, 0, '2024-01-01', '2024-01-01 10:00:00', 5), "
        "(2, 0, '0000-00-00', '0000-00-00 00:00:00', 18446744073709551615), "
        "(3, 0, '2024-00-15', '2024-05-00 10:00:00', 9223372036854775808)"
    )
    return cols, rows, {(i, c) for i in (2, 3) for c in ("d", "dt", "big")}


@pytest.mark.parametrize("mode", MODES)
def test_values_that_cannot_be_loaded(source, spark, mode):
    if source.engine == "sqlserver":
        pytest.skip("SQL Server has no such values")
    cols, rows, lost = _odd_values(source)
    table = f"odd_{mode}"
    source.execute(
        f"CREATE TABLE {source.table(table)} (id int PRIMARY KEY, grp int, "
        + ", ".join(f"{source.quote(c.name)} {c.ddl} NULL" for c in cols)
        + ")"
    )
    if source.engine != "postgres":
        source.execute("SET SESSION sql_mode = ''")
    source.execute(f"INSERT INTO {source.table(table)} VALUES {rows}")
    if source.engine != "postgres":
        source.execute("SET SESSION sql_mode = DEFAULT")
    views = Views(spark)
    spec = {"name": "odd", "source": {"connection": "src", "table": source.table(table)},
            "target": {"table": views(copy_of(spark, source, table, cols))}, "keys": ["id"],
            "recheck": False}  # fmt: skip
    with pytest.MonkeyPatch.context() as patch:
        _use(patch, mode)
        found = dqparity.run(
            [spec], {"connections": source.settings()}, spark=spark, results=False, raise_on_fail=False, verbose=False
        ).tables[0]
    views.drop()
    assert found.status.value == "fail", _summary(found)
    assert not [c for c in found.checks if c.status.value == "error"], _summary(found)
    assert {(int(m.keys["id"]), m.column) for m in found.mismatches} == lost, _summary(found)
    assert {m.kind for m in found.mismatches} == {"different"}
    reasons = sorted({(m.column, m.reason) for m in found.mismatches})
    print(f"{source.name} {mode}: {reasons}")
    assert all("can't be read" in r or r == "NULL in target" for _, r in reasons), reasons


# Re-check, and several databases in one run


def test_a_planted_error_is_still_there_on_the_recheck(source, wide, spark):
    views = Views(spark)
    plant = next(p for p in planted.plants(source.engine) if p.name == "amount_cent")
    spec = {"name": "again", "source": {"connection": "src", "table": source.table("wide")},
            "target": {"table": views(plant.change(wide))}, "keys": ["id"], "recheck": "1s"}  # fmt: skip
    table = dqparity.run(
        [spec], {"connections": source.settings()}, spark=spark, results=False, raise_on_fail=False, verbose=False
    ).tables[0]
    views.drop()
    assert table.rechecked and is_found(plant.expect)(table) == [], _summary(table)


@pytest.mark.parametrize("mode", MODES)
def test_tables_of_several_databases_in_one_run(spark, mode):
    sources = []
    for name in ("POSTGRES", "MYSQL", "SQLSERVER"):
        variable = "DQPARITY_TEST_TOKEN" if name == "SQLSERVER" else f"DQPARITY_TEST_{name}"
        if os.environ.get(variable):
            sources.append(Source(name))
    if len(sources) < 2:
        pytest.skip("needs two databases")
    cols = [planted.Col("amount", "decimal(18,2)", "decimal(18,2)", lambda i: None)]
    views = Views(spark)
    specs, settings, expected = [], {}, {}
    try:
        for source in sources:
            key = source.name.lower()
            source.create_schema()
            source.execute(f"CREATE TABLE {source.table('pair')} (id int PRIMARY KEY, grp int, amount decimal(18,2))")
            source.insert("pair", cols, [[i, 0, Decimal(i)] for i in range(1, 101)])
            frame = copy_of(spark, source, "pair", cols)
            source.settle("pair")
            settings |= source.settings(key)
            for case, target in (("clean", frame), ("wrong", _at_amount(frame, 7))):
                expected[f"{key}_{case}"] = case
                specs.append(
                    {"name": f"{key}_{case}", "source": {"connection": key, "table": source.table("pair")},
                     "target": {"table": views(target)}, "keys": ["id"], "recheck": False}
                )  # fmt: skip
        with pytest.MonkeyPatch.context() as patch:
            _use(patch, mode)
            result = dqparity.run(
                specs, {"connections": settings}, spark=spark, results=False, raise_on_fail=False, verbose=False
            )
    finally:
        for source in sources:
            source.drop_schema()
    views.drop()
    for table in result.tables:
        wanted = [] if expected[table.name] == "clean" else [("different", 7, "amount", "1.00 higher in target")]
        assert _found(table) == wanted, _summary(table)
        assert table.status.value == ("fail" if wanted else "pass"), _summary(table)


# Duplicates


@pytest.mark.parametrize("mode", MODES)
def test_duplicates(source, spark, mode):
    """Repeated keys, rows and columns, with the database as the source and as the target."""
    table = f"rep_{mode}"
    cols = [planted.Col("name", "varchar(20)", "string", lambda i: None)]
    source.execute(f"CREATE TABLE {source.table(table)} (id int NULL, grp int NULL, name varchar(20) NULL)")
    # A key twice with another name, a whole row twice, NULL keys, and names that only a collation finds equal.
    rows = [
        [1, 1, "a"],
        [1, 1, "A"],
        [2, 2, "b"],
        [2, 2, "b"],
        [None, 3, "c"],
        [None, 4, "d"],
        [3, 5, "e"],
        [4, 6, "E "],
    ]
    source.insert(table, cols, rows)
    source.settle(table)
    views = Views(spark)
    clean = spark.createDataFrame([tuple(row) for row in rows], "id int, grp int, name string")
    more = clean.union(spark.createDataFrame([(3, 5, "e"), (3, 5, "e")], clean.schema))
    fewer = clean.where("NOT (id <=> 2)")

    def found(there: Any, here: Any, **options: Any) -> Any:
        spec = {"name": "repeats", "source": there, "target": here, "recheck": False} | options
        with pytest.MonkeyPatch.context() as patch:
            _use(patch, mode)
            run = dqparity.run(
                [spec], {"connections": source.settings()}, metrics=["duplicates"], spark=spark, results=False,
                raise_on_fail=False, verbose=False,
            )  # fmt: skip
        [check] = run.tables[0].checks
        listed = {(tuple(m.keys.values()), m.reason) for m in run.tables[0].mismatches}
        return check.status.value, check.message, listed

    database = {"connection": "src", "table": source.table(table)}
    same, loaded_twice, lost = ({"table": views(frame)} for frame in (clean, more, fewer))
    by_name = {"checks": [{"duplicates": {"columns": ["name"]}}], "show_values": True}

    said = "Source and target have the same 3 repeated rows, by id"
    assert found(database, same, keys=["id"]) == found(same, database, keys=["id"]) == ("pass", said, set())
    assert found(database, same)[1] == "Source and target have the same 1 repeated row, by the whole row"
    assert found(database, same, **by_name)[1] == "Source and target have the same 1 repeated row, by name"
    assert found(database, loaded_twice, keys=["id"]) == (
        "fail",
        "Target has 2 more repeated rows than source (5 against 3), by id",
        {(("3",), "3 rows in target, 1 in source")},
    )
    assert found(database, loaded_twice, **by_name)[2] == {(("e",), "3 rows in target, 1 in source")}
    # The database as the target, where its own query lists the keys.
    status, message, listed = found(lost, database, keys=["id"])
    assert (status, message) == ("fail", "Target has 1 more repeated row than source (3 against 2), by id")
    assert listed == {(("2",), "2 rows in target, 0 in source")}
    assert found(database, lost, keys=["id"])[0] == "warn"
    views.drop()
