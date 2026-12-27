"""SQL Server, Azure SQL, Fabric SQL database and Fabric warehouse: three ways to query them, and the side."""

from __future__ import annotations

import contextlib
import hashlib
import re
import struct
import threading
import time
import uuid
from collections.abc import Callable, Sequence
from datetime import date, datetime
from datetime import time as clock_time
from decimal import Decimal
from typing import Any

from ..config import split_name
from ..dialects.base import Dialect
from ..dialects.tsql import TSql
from ..errors import ConfigError, ConnectionFailed, LoginFailed, Unreachable
from ..model import Column, ConnectionSpec
from .auth import sql_login, sql_token
from .base import (
    LOGIN_TIMEOUT,
    RETRY_WAITS,
    DatabaseSide,
    Described,
    Failure,
    SparkClient,
    SqlClient,
    check_server_exists,
    connect_patiently,
    failure,
)

ODBC_DRIVERS = ("ODBC Driver 18 for SQL Server", "ODBC Driver 17 for SQL Server")
_TRANSIENT = {40613, 40197, 40501, 49918, 49919, 49920, 10928, 10929, 10053, 10054, 10060}
_JDBC_DRIVER = "com.microsoft.sqlserver.jdbc.SQLServerDriver"
_ACCESS_TOKEN = 1256  # the ODBC connection attribute that takes an Entra token
_WAREHOUSE_EDITION = 11
_DIALECT = TSql()

# The first pattern found in the engine's message decides what to tell the user.
FAILURES = (
    Failure(
        r"\((4060|40532)\)|Cannot open database",
        "The server or database wasn't found, or this sign-in can't open it. Check both names and your permissions.",
    ),
    Failure(
        r"\(40615\)|is not allowed to access the server",
        "The server's firewall refused the connection. Allow this address.",
        Unreachable,
    ),
    Failure(
        r"\(1222\)|Lock request time ?out",
        "Timed out waiting for a lock because something is writing to the table. Run again when the load has finished.",
    ),
    Failure(
        r"\(3961\)|modified by a DDL statement",
        "The table's definition changed while it was being read. A new table in a Fabric SQL database does this once, "
        "when its mirroring starts. Run again.",
    ),
    Failure(
        r"\(208\)|Invalid object name",
        "The table wasn't found. Check the schema and table name, and that you can read it.",
    ),
    Failure(
        r"\(18456\)|Login failed|Authentication failed|token is expired",
        "Login failed. Check the user or token, and that it has access to this database.",
        LoginFailed,
    ),
    Failure(
        r"08001|08S01|TCP Provider|TCP/IP connection|Login timeout|Named Pipes|Communication link|Cannot open server",
        "Couldn't reach the server. Check the server name, port, firewall and network.",
        Unreachable,
    ),
)


def _failure(connection: str, error: BaseException, secrets: Sequence[str] = ()) -> ConnectionFailed:
    return failure(connection, error, FAILURES, secrets)


def _is_transient(message: str) -> bool:
    return any(int(number) in _TRANSIENT for number in re.findall(r"\((\d+)\)", message))


def _server_address(spec: ConnectionSpec) -> tuple[str, int | None]:
    """Host, with any instance name, and port from "host", "host,port" or "host\\instance"."""
    server = spec.server.strip()
    if server.lower().startswith("tcp:"):
        server = server[4:]
    host, comma, port = server.partition(",")
    if not comma:
        return host, spec.port
    if not port.strip().isdigit() or spec.port not in (None, int(port)):
        raise ConfigError(f"{spec.name}: give one port number, either in server or in port.")
    return host.strip(), int(port)


def _braced(value: str) -> str:
    return "{" + value.replace("}", "}}") + "}"


def _odbc_string(spec: ConnectionSpec, driver: str | None, login: tuple[str, str] | None, token: str | None) -> str:
    """The connection string. A driver of None means mssql_python, which sets the driver and app name itself."""
    host, port = _server_address(spec)
    settings = {"Driver": driver, "APP": "dqparity"} if driver else {}
    settings["Server"] = f"{host},{port}" if port else host
    settings["Database"] = spec.database
    if login:
        settings["UID"], settings["PWD"] = login
    if driver and token:
        # The driver manager pools connections by this string alone, and the token isn't in it. Without something
        # that differs per token, one sign-in would be handed another's session. mssql_python refuses the keyword.
        settings["Description"] = hashlib.sha256(token.encode()).hexdigest()[:16]
    parts = [f"{name}={_braced(value)}" for name, value in settings.items()]
    parts.append(f"Encrypt={'yes' if spec.encrypt else 'no'}")
    parts.append(f"TrustServerCertificate={'yes' if spec.trust_server_certificate else 'no'}")
    if spec.read_only_replica:
        parts.append("ApplicationIntent=ReadOnly")
    return ";".join(parts) + ";"


def jdbc_url(spec: ConnectionSpec) -> str:
    """The JDBC url of a connection. It holds no credentials."""

    def value(text: str) -> str:
        return _braced(text) if re.search(r"[\[\]{}=;?*()!@\s]", text) else text

    host, port = _server_address(spec)
    settings = [
        f"jdbc:sqlserver://{host}:{port}" if port else f"jdbc:sqlserver://{host}",
        f"databaseName={value(spec.database)}",
        f"encrypt={str(spec.encrypt).lower()}",
        f"trustServerCertificate={str(spec.trust_server_certificate).lower()}",
        f"loginTimeout={LOGIN_TIMEOUT}",
        "applicationName=dqparity",
    ]
    if spec.read_only_replica:
        settings.append("applicationIntent=ReadOnly")
    return ";".join(settings)


def find_odbc() -> tuple[Any, str | None] | None:
    """The ODBC module to use and its driver name (None for mssql_python), or None when neither is installed."""
    try:
        import pyodbc

        installed = pyodbc.drivers()
        driver = next((name for name in ODBC_DRIVERS if name in installed), None)
        if driver:
            return pyodbc, driver
    except ImportError:
        pass
    try:
        import mssql_python
    except ImportError:
        return None
    return mssql_python, None


def _native_type(description: Sequence[Any]) -> str:
    """The SQL type of a column, worked out from an ODBC cursor's description of it."""
    _, kind, _, size, precision, scale, _ = description[:7]
    length = size if size and size <= 8000 else "max"
    names = {
        bool: "bit",
        int: {3: "tinyint", 5: "smallint", 10: "int"}.get(precision, "bigint"),
        float: "real" if precision <= 24 else "float",
        Decimal: f"decimal({precision},{scale})",
        date: "date",
        datetime: f"datetime2({scale})",
        clock_time: f"time({scale})",
        str: f"varchar({length})",
        bytes: f"varbinary({length})",
        bytearray: f"varbinary({length})",
        uuid.UUID: "uniqueidentifier",
    }
    return names.get(kind, kind.__name__)


class OdbcClient:
    """One ODBC connection, kept for the life of a side so that its queries see the same data."""

    def __init__(
        self,
        spec: ConnectionSpec,
        retry_waits: Sequence[float] = RETRY_WAITS,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self._name = spec.name
        self._lock = threading.Lock()
        self._secrets: tuple[str, ...] = ()
        self._connection = self._connect(spec, retry_waits, sleep)
        self._prepare()

    def _connect(self, spec: ConnectionSpec, retry_waits: Sequence[float], sleep: Callable[[float], None]) -> Any:
        found = find_odbc()
        if found is None:
            raise ConfigError(
                f"{spec.name}: no ODBC driver for SQL Server is installed. Install pyodbc with ODBC Driver 18, "
                "or mssql-python, or set driver: jdbc and run with Spark."
            )
        module, driver = found
        check_server_exists(self._name, _server_address(spec)[0].split("\\")[0])  # before any secret is asked for
        login = sql_login(spec.auth)
        token = None
        options: dict[str, Any] = {"autocommit": True}
        if driver:
            options["timeout"] = LOGIN_TIMEOUT  # pyodbc's login timeout; mssql_python means something else by it
        if login:
            self._secrets = (login[1], _braced(login[1]))
        else:
            token = sql_token(spec.auth)
            assert token is not None  # an auth setting is either a login or a token
            encoded = token.encode("utf-16-le")
            options["attrs_before"] = {_ACCESS_TOKEN: struct.pack(f"<I{len(encoded)}s", len(encoded), encoded)}
            self._secrets = (token,)
        connection_string = _odbc_string(spec, driver, login, token)
        refused: list[Exception] = []

        def is_temporary(error: Exception) -> bool:
            if _is_transient(str(error)):
                return True
            # Fabric has refused a good token for a moment. Only once, and never a password: that can lock the account.
            if token is None or refused or not isinstance(_failure(self._name, error, self._secrets), LoginFailed):
                return False
            refused.append(error)
            return True

        try:
            return connect_patiently(
                lambda: module.connect(connection_string, **options),
                is_temporary,
                retry_waits,
                sleep,
            )
        except Exception as error:
            raise _failure(self._name, error, self._secrets) from None

    def _prepare(self) -> None:
        """Be a polite reader, and use one snapshot for all queries where the database allows it."""
        self._try("SET LOCK_TIMEOUT 30000")
        self._try("SET DEADLOCK_PRIORITY LOW")
        if self._snapshot_allowed() and self._try("SET TRANSACTION ISOLATION LEVEL SNAPSHOT"):
            self._connection.autocommit = False

    def _snapshot_allowed(self) -> bool:
        try:
            if is_warehouse(self):
                return True
            # By name: on Azure SQL, DB_ID() can differ from the database_id in sys.databases.
            state = self.rows(
                "SELECT CAST(snapshot_isolation_state AS int) AS state FROM sys.databases WHERE name = DB_NAME()"
            )
        except ConnectionFailed:
            return False
        return bool(state) and state[0][0] == 1

    def _try(self, statement: str) -> bool:
        """Run a session setting, and say whether it was allowed."""
        try:
            self._execute(statement, lambda cursor: None)
        except ConnectionFailed:
            return False
        return True

    def _execute(self, sql: str, read: Callable[[Any], Any]) -> Any:
        with self._lock:
            try:
                cursor = self._connection.cursor()
                try:
                    cursor.execute(sql)
                    return read(cursor)
                finally:
                    cursor.close()
            except Exception as error:
                raise _failure(self._name, error, self._secrets) from None

    def rows(self, sql: str) -> list[tuple[Any, ...]]:
        return self._execute(sql, lambda cursor: [tuple(row) for row in cursor.fetchall()])

    def describe_query(self, sql: str) -> list[Described]:
        return self._execute(
            f"SELECT TOP 0 * FROM (\n{sql}\n) AS q",
            lambda cursor: [(column[0], _native_type(column), bool(column[6])) for column in cursor.description],
        )

    def close(self) -> None:
        # A connection that already dropped has nothing left to release, and closing mustn't hide a result.
        with contextlib.suppress(Exception):
            self._connection.rollback()
        with contextlib.suppress(Exception):
            self._connection.close()


class JdbcClient(SparkClient):
    """Queries through Spark's JDBC reader."""

    def __init__(self, spec: ConnectionSpec, spark: Any) -> None:
        super().__init__(spec, spark, FAILURES)
        self._url = jdbc_url(spec)
        self._auth = spec.auth
        self._login = sql_login(spec.auth)

    def rows(self, sql: str) -> list[tuple[Any, ...]]:
        options = {"url": self._url, "driver": _JDBC_DRIVER, "query": sql}
        if self._login:
            options["user"], options["password"] = self._login
            secret = self._login[1]
        else:
            secret = options["accessToken"] = sql_token(self._auth) or ""
        return self._collect(lambda: self._spark.read.format("jdbc").options(**options).load(), (secret,))


def is_warehouse(client: Any) -> bool:
    """Whether this is a Fabric warehouse, which lacks some of SQL Server's catalog."""
    edition = client.rows("SELECT CAST(SERVERPROPERTY('EngineEdition') AS int) AS edition")
    return edition[0][0] == _WAREHOUSE_EDITION


def _quoted(parts: Sequence[str]) -> str:
    return ".".join(_DIALECT.quote(part) for part in parts)


def _catalog(database: Sequence[str]) -> str:
    """The prefix that reads another database's catalog views; empty for the current one."""
    return f"{_quoted(database)}." if database else ""


def _result_set_columns(client: SqlClient, label: str, statement: str) -> list[Described]:
    rows = client.rows(
        "SELECT column_ordinal AS column_ordinal, name AS column_name, "
        "COALESCE(system_type_name, user_type_name) AS type_name, CAST(is_nullable AS int) AS is_nullable, "
        "error_number AS error_number, error_message AS error_message "
        f"FROM sys.dm_exec_describe_first_result_set({_DIALECT.literal(statement)}, NULL, 0) "
        "WHERE ISNULL(is_hidden, 0) = 0"
    )
    for *_, number, message in rows:
        if message:
            raise _failure(label, Exception(f"{message} ({number})"))
    if any(row[1] is None for row in rows):
        raise ConfigError(f"{label}: every column of a query needs a name. Add an alias to each expression.")
    return [(name, native, bool(nullable)) for _, name, native, nullable, _, _ in sorted(rows)]


def _sys_type(name: str, max_length: int, precision: int, scale: int) -> str:
    """The type as written in SQL, from sys.columns, where lengths are in bytes and -1 means max."""
    if name in ("decimal", "numeric"):
        return f"{name}({precision},{scale})"
    if name in ("datetime2", "datetimeoffset", "time"):
        return f"{name}({scale})"
    if name in ("char", "varchar", "binary", "varbinary", "nchar", "nvarchar"):
        if max_length == -1:
            return f"{name}(max)"
        return f"{name}({max_length // 2 if name.startswith('n') else max_length})"
    return name


def _catalog_columns(client: SqlClient, database: Sequence[str], condition: str) -> dict[str, list[Described]]:
    """The columns of every table that meets the condition, from the catalog views."""
    catalog = _catalog(database)
    rows = client.rows(
        "SELECT o.name AS table_name, c.column_id AS column_id, c.name AS column_name, t.name AS type_name, "
        "c.max_length AS max_length, c.precision AS type_precision, c.scale AS type_scale, "
        "CAST(c.is_nullable AS int) AS is_nullable "
        f"FROM {catalog}sys.objects AS o JOIN {catalog}sys.schemas AS s ON s.schema_id = o.schema_id "
        f"JOIN {catalog}sys.columns AS c ON c.object_id = o.object_id "
        f"JOIN {catalog}sys.types AS t ON t.user_type_id = c.user_type_id WHERE {condition}"
    )
    tables: dict[str, list[Described]] = {}
    for table, _, name, native, max_length, precision, scale, nullable in sorted(rows):
        described = (name, _sys_type(native, max_length, precision, scale), bool(nullable))
        tables.setdefault(table, []).append(described)
    return tables


class SqlServerSide(DatabaseSide):
    """A table or query in SQL Server or a Fabric warehouse."""

    dialect: Dialect = _DIALECT
    known = FAILURES
    _clock = (
        "SELECT CONVERT(nvarchar(30), SYSDATETIME(), 126) AS local_time, "
        "CONVERT(nvarchar(30), SYSUTCDATETIME(), 126) AS utc_time"
    )

    def _described(self) -> list[Described]:
        table, query = self.relation.table, self.relation.query
        if not is_warehouse(self._client):
            statement = f"SELECT * FROM {_quoted(table)}" if table else query
            assert statement is not None  # a relation has a table or a query
            return _result_set_columns(self._client, self.label, statement)
        if query is not None:
            return self._client.describe_query(query)
        assert table is not None
        condition = f"o.object_id = OBJECT_ID({_DIALECT.literal(_quoted(table))})"
        found = _catalog_columns(self._client, table[:-2], condition)
        if not found:
            raise _failure(self.label, Exception(f"Invalid object name '{'.'.join(table)}'."))
        return next(iter(found.values()))

    @classmethod
    def schemas(cls, client: SqlClient) -> list[str]:
        rows = client.rows(
            "SELECT DISTINCT s.name AS schema_name FROM sys.tables AS t "
            "JOIN sys.schemas AS s ON s.schema_id = t.schema_id WHERE t.is_ms_shipped = 0"
        )
        return sorted(row[0] for row in rows)

    @classmethod
    def tables(cls, client: SqlClient, schema: str) -> dict[str, list[Column]]:
        *database, name = split_name(schema)
        found = _catalog_columns(client, database, f"o.type = 'U' AND s.name = {_DIALECT.literal(name)}")
        return {
            table: [Column(column, _DIALECT.parse_type(native), nullable) for column, native, nullable in columns]
            for table, columns in found.items()
        }

    @classmethod
    def primary_keys(cls, client: SqlClient, schema: str) -> dict[str, list[str]]:
        *database, name = split_name(schema)
        catalog = _catalog(database)
        rows = client.rows(
            "SELECT t.name AS table_name, ic.key_ordinal AS key_ordinal, c.name AS column_name "
            f"FROM {catalog}sys.tables AS t "
            f"JOIN {catalog}sys.schemas AS s ON s.schema_id = t.schema_id "
            f"JOIN {catalog}sys.indexes AS i ON i.object_id = t.object_id AND i.is_primary_key = 1 "
            f"JOIN {catalog}sys.index_columns AS ic ON ic.object_id = i.object_id AND ic.index_id = i.index_id "
            f"JOIN {catalog}sys.columns AS c ON c.object_id = ic.object_id AND c.column_id = ic.column_id "
            f"WHERE ic.key_ordinal > 0 AND s.name = {_DIALECT.literal(name)}"
        )
        keys: dict[str, list[str]] = {}
        for table, _, column in sorted(rows):
            keys.setdefault(table, []).append(column)
        return keys
