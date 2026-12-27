"""MySQL and MariaDB: the client and the side."""

from __future__ import annotations

import contextlib
import socket
import ssl
import threading
import time
from collections.abc import Callable, Sequence
from typing import Any

from ..config import split_name
from ..dialects.base import Dialect
from ..dialects.mysql import MySql
from ..errors import ConfigError, ConnectionFailed, LoginFailed, Unreachable
from ..model import Column, ConnectionSpec
from ..platforms import local_path
from .auth import sql_login
from .base import (
    LOGIN_TIMEOUT,
    RETRY_WAITS,
    DatabaseSide,
    Described,
    Failure,
    SqlClient,
    check_server_exists,
    connect_patiently,
    failure,
)

_PORT = 3306
# The longest wait for the server's answer to one query. Signing in waits LOGIN_TIMEOUT only.
_QUERY_TIMEOUT = 3600
_TOO_BUSY = {1040, 1053, 1203}
_BROKEN = {2003, 2006, 2013}
_DIALECT = MySql()

# The first pattern found in the engine's message decides what to tell the user. The words are matched as well as the
# numbers, because a pipeline passes on the server's message without its number.
FAILURES = (
    # First: this error quotes a piece of the query, which can look like anything.
    Failure(
        r"max_allowed_packet",
        "A row or value is longer than the server's max_allowed_packet. Raise that server setting.",
    ),
    Failure(
        r"\((3118|4151)\)|account is locked",
        "The server refused the sign-in because the account is locked. Ask the database's administrator to unlock it.",
        LoginFailed,
    ),
    Failure(
        r"\((3955|4150)\)|blocked because of too many credential errors|consecutive failed logins",
        "The server blocked this account after too many wrong passwords. Ask the database's administrator to unblock "
        "it, and check the password before trying again.",
        LoginFailed,
    ),
    Failure(
        r"\((1862|1820)\)|password has expired|must reset your password",
        "The server refused the sign-in because the password has expired. Set a new password.",
        LoginFailed,
    ),
    Failure(
        r"\((1251|2059)\)|Authentication plugin .*(not configured|cannot be loaded)|does not support authentication",
        "This account signs in in a way that dqparity can't. Use an account with mysql_native_password or "
        "caching_sha2_password.",
        LoginFailed,
    ),
    Failure(
        r"\(1044\)|Access denied for user .* to database",
        "This sign-in has no right to the database. Ask for SELECT on it, or check its name.",
    ),
    Failure(
        r"\((1045|1698)\)|Access denied for user",
        "The server refused the sign-in. Check the user name and the password.",
        LoginFailed,
    ),
    Failure(r"\(1049\)|Unknown database", "There is no database with this name. Check the name."),
    Failure(
        r"\((1142|1143)\)|command denied to user",
        "This sign-in may not read the table or one of its columns. Ask for SELECT on it.",
    ),
    Failure(
        r"\(1146\)|Table '.*' doesn't exist",
        "The table wasn't found. Check the database and table names, and that this sign-in may read the table.",
    ),
    Failure(r"\(1060\)|Duplicate column name", "Two columns of the query have the same name. Give each its own alias."),
    Failure(
        r"\(1130\)|is not allowed to connect to this",
        "The server doesn't accept connections from this address. Ask the database's administrator to allow it.",
        Unreachable,
    ),
    Failure(
        r"\(1129\)|is blocked because of many connection errors",
        "The server has blocked this address after many broken connections. Ask the database's administrator to "
        "flush the host cache.",
        Unreachable,
    ),
    Failure(
        r"\((3159|4106)\)|insecure transport are prohibited",
        "The server only accepts encrypted connections. Leave encrypt on.",
        Unreachable,
    ),
    Failure(
        r"SSL is required but the server doesn't support it",
        "The server offers no encryption (TLS). Turn TLS on at the server, or set encrypt: false if the network "
        "between here and the server is trusted.",
        Unreachable,
    ),
    # Before the general certificate failure, whose words this one holds too.
    Failure(
        r"Hostname mismatch|IP address mismatch|subject alternative name|RemoteCertificateNameMismatch",
        "The server's certificate doesn't name this server. Use the name that is in the certificate, or keep ca_file "
        "and add trust_server_certificate: true, then the authority is still checked and only the name isn't. "
        "(Without ca_file that setting checks nothing.)",
        Unreachable,
    ),
    Failure(
        r"CERTIFICATE_VERIFY_FAILED|certificate verify failed|remote certificate is invalid|\[SSL"
        r"|SSL Authentication Error|SSL connection error",
        "No trusted encrypted connection could be made. Set ca_file to the certificate of the authority that signed "
        "the server's certificate. Or set trust_server_certificate: true without ca_file to skip the check, or "
        "encrypt: false to connect without encryption.",
        Unreachable,
    ),
    Failure(
        r"\((1040|1203)\)|Too many connections|max_user_connections",
        "The server has no free connection. Try again later, or check fewer tables at the same time.",
    ),
    Failure(
        r"\(1226\)|has exceeded the '\w+' resource",
        "This account has used up a limit the server sets for it, often per hour. Try again later or raise the limit.",
    ),
    Failure(
        r"\((1205|1213)\)|Lock wait timeout|Deadlock found",
        "Timed out waiting for a lock because something is writing to the table. Run again when the load has finished.",
    ),
    Failure(
        r"\((3024|1969)\)|maximum statement execution time exceeded|max_statement_time exceeded",
        "The server stopped the query because it took longer than the server allows. Check less at once with a "
        "filter, or raise the server's statement time limit.",
    ),
    Failure(r"\(1317\)|Query execution was interrupted", "The query was cancelled on the server. Run it again."),
    Failure(
        r"\(1412\)|Table definition has changed",
        "The table's definition changed while it was being checked. Run again when the change has finished.",
    ),
    Failure(r"\(1053\)|Server shutdown in progress", "The server is shutting down. Try again when it is back."),
    Failure(
        r"\(2003\)|Can't connect to (MySQL|MariaDB) server|Unable to connect to any of the specified MySQL hosts",
        "Couldn't reach the server. Check the server name, port, firewall and network.",
        Unreachable,
    ),
    Failure(
        r"\((2006|2013)\)|server has gone away|Lost connection|the connection is closed",
        "The connection to the server was lost or timed out. Check the network, port and firewall, and run again.",
        Unreachable,
    ),
)


def _failure(connection: str, error: BaseException, secrets: Sequence[str] = ()) -> ConnectionFailed:
    # pymysql's errors are (number, message), and only the last argument would be shown.
    if len(error.args) == 2 and isinstance(error.args[0], int):
        number, message = error.args
        error = Exception(f"{message} ({number})" if number else "the connection is closed")
    return failure(connection, error, FAILURES, secrets)


def _is_temporary(error: Exception) -> bool:
    number = error.args[0] if error.args else None
    if number in _TOO_BUSY:
        return True
    # A time-out has already taken LOGIN_TIMEOUT, and the next way of reading the source waits for the last try.
    cause = getattr(error, "original_exception", None)
    if isinstance(cause, TimeoutError) or (number == 2013 and "timed out" in str(error)):
        return False
    # A name that doesn't exist or a certificate that isn't trusted will be the same next time.
    return number in _BROKEN and not isinstance(
        cause, (socket.gaierror, ssl.SSLError, ssl.CertificateError, UnicodeError)
    )


def _tls(spec: ConnectionSpec) -> dict[str, Any]:
    """pymysql's arguments for the connection's encryption settings."""
    if not spec.encrypt:
        return {"ssl_disabled": True}
    path = local_path(spec.ca_file) if spec.ca_file else None
    try:
        context = ssl.create_default_context(cafile=path)
    except (OSError, ValueError):
        raise ConfigError(
            f"{spec.name}: ca_file {spec.ca_file} can't be read as certificates. Give a file in PEM form."
        ) from None
    # Python 3.13 also rejects certificates that lack fields MySQL's own certificates don't have.
    context.verify_flags &= ~ssl.VERIFY_X509_STRICT
    if spec.trust_server_certificate:
        context.check_hostname = False  # the name never counts then
        if not spec.ca_file:
            context.verify_mode = ssl.CERT_NONE  # and with no authority given, nothing does
    return {"ssl": context}


def _native_type(field: Any) -> str:
    """The type as information_schema would name it, worked out from the description of a result's column."""
    code, flags, length, scale = field.type_code, field.flags, field.length, field.scale
    unsigned = " unsigned" if flags & 32 else ""
    if flags & 64:  # zerofill, where the display width is part of the value's text
        unsigned = " unsigned zerofill"
    binary = field.charsetnr == 63
    if code in (1, 2, 3, 8, 9):
        name = {1: "tinyint", 2: "smallint", 3: "int", 8: "bigint", 9: "mediumint"}[code]
        if flags & 64 or (code == 1 and length == 1 and not unsigned):
            name = f"{name}({length})"
        return name + unsigned
    if code in (4, 5):
        shown = f"({length},{scale})" if scale < 31 else ""  # 31 says that the decimals aren't fixed
        return ("float" if code == 4 else "double") + shown + unsigned
    if code in (0, 246):
        # The length counts the sign and the decimal point too.
        precision = length - (scale > 0) - (not flags & 32)
        return f"decimal({max(precision, scale, 1)},{scale})" + unsigned
    if code in (7, 11, 12):
        name = {7: "timestamp", 11: "time", 12: "datetime"}[code]
        return f"{name}({min(scale, 6)})" if scale else name
    if code == 16:
        return f"bit({length})"
    if flags & 2048:  # SET
        return f"varchar({length // 4})"
    if flags & 256:  # ENUM
        return f"varchar({length // 4})"
    if code in (15, 253, 254):
        fixed = code == 254
        if binary:
            return f"{'binary' if fixed else 'varbinary'}({length})"
        # Text arrives in utf8mb4, whose characters take up to 4 bytes.
        return f"{'char' if fixed else 'varchar'}({length // 4})"
    if code in (249, 250, 251, 252):
        size = length if binary else length // 4
        prefix = "tiny" if size <= 255 else "" if size <= 65535 else "medium" if size <= 16777215 else "long"
        return prefix + ("blob" if binary else "text")
    names = {10: "date", 14: "date", 13: "year", 242: "vector", 245: "json", 255: "geometry"}
    return names.get(code, "unknown")


class MySqlClient:
    """One connection, kept for the life of a side so that its queries see the same data."""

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
        try:
            import pymysql
        except ImportError:
            raise ConfigError(
                f"{spec.name}: the pymysql package is needed for MySQL and MariaDB. Run %pip install pymysql, "
                "or add it to the environment."
            ) from None
        check_server_exists(spec.name, spec.server)  # before any secret is asked for
        login = sql_login(spec.auth)
        if login is None:
            raise ConfigError(
                f"{spec.name}: MySQL and MariaDB need a user name and password. Set auth to {{user, password}} or "
                "to a Fabric connection that holds them."
            )
        user, password = login
        self._secrets = (password,)
        arguments: dict[str, Any] = {
            "host": spec.server,
            "port": spec.port or _PORT,
            "database": spec.database or None,
            "user": user,
            "connect_timeout": LOGIN_TIMEOUT,  # covers only the TCP connection
            "read_timeout": LOGIN_TIMEOUT,
            "write_timeout": LOGIN_TIMEOUT,
            "program_name": "dqparity",
            "charset": "utf8mb4",
            "autocommit": True,
            **_tls(spec),
        }
        try:
            arguments["password"] = password.encode()  # pymysql would send text as latin-1
            connection = connect_patiently(lambda: pymysql.connect(**arguments), _is_temporary, retry_waits, sleep)
        except RuntimeError as error:
            # pymysql's way of saying that a package for this kind of sign-in is missing.
            if "package is required" not in str(error):
                raise _failure(self._name, error, self._secrets) from None
            package = "pynacl" if "pynacl" in str(error) else "cryptography"
            advice = "" if spec.encrypt else " Or set encrypt back to true, which needs no extra package."
            raise ConfigError(
                f"{self._name}: this account's way of signing in needs the {package} package. "
                f"Run %pip install {package}, or add it to the environment.{advice}"
            ) from None
        except Exception as error:
            raise _failure(self._name, error, self._secrets) from None
        # pymysql has one time-out for signing in and for queries, and no public way to change it afterwards.
        connection._read_timeout = _QUERY_TIMEOUT
        return connection

    def _prepare(self) -> None:
        """Refuse writes, give up soon on a lock, and read everything from one snapshot."""
        try:
            for statement in (
                # READ ONLY for the session too: a statement such as CREATE TABLE ends a transaction and would run.
                "SET SESSION TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY",
                "SET SESSION lock_wait_timeout = 30",
                "SET SESSION innodb_lock_wait_timeout = 30",
                "START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY",
            ):
                self.rows(statement)
        except ConnectionFailed:
            self.close()
            raise

    def _execute(self, sql: str, read: Callable[[Any], Any]) -> Any:
        with self._lock:
            try:
                with self._connection.cursor() as cursor:
                    cursor.execute(sql)  # without arguments, so a % in the query stays as it is
                    return read(cursor)
            except Exception as error:
                raise _failure(self._name, error, self._secrets) from None

    def rows(self, sql: str) -> list[tuple[Any, ...]]:
        return self._execute(sql, lambda cursor: [tuple(row) for row in cursor.fetchall()])

    def describe_query(self, sql: str) -> list[Described]:
        # Only the result's own fields tell unsigned, binary and the length in bytes apart.
        return self._execute(
            f"SELECT * FROM (\n{sql}\n) AS q LIMIT 0",
            lambda cursor: [(field.name, _native_type(field), not field.flags & 1) for field in cursor._result.fields],
        )

    def close(self) -> None:
        # A connection that already dropped has nothing left to release, and closing mustn't hide a result.
        with self._lock:
            with contextlib.suppress(Exception):
                self._connection.rollback()
            with contextlib.suppress(Exception):
                self._connection.close()


def _text(value: Any) -> str:
    """Text from a catalog, which some servers send as bytes."""
    return value.decode() if isinstance(value, (bytes, bytearray)) else str(value)


def _utf8(column: str, alias: str) -> str:
    return f"CONVERT({column} USING utf8mb4) AS {alias}"


_COLUMN_FIELDS = ", ".join(
    (
        _utf8("c.column_name", "column_name"),
        _utf8("c.column_type", "column_type"),
        _utf8("c.is_nullable", "is_nullable"),
        "c.ordinal_position AS ordinal_position",
    )
)


def _exact(rows: list[tuple[str, ...]], wanted: Sequence[str | None]) -> list[tuple[str, ...]]:
    """The rows whose first values are spelled as wanted, or all of them when none are.

    A catalog can ignore case, so that "orders" also finds "Orders". A server that ignores case itself has only one.
    """
    for position, name in enumerate(wanted):
        matching = [row for row in rows if row[position] == name]
        rows = matching or rows
    return rows


def _database(client: SqlClient, schema: str) -> str:
    parts = split_name(schema)
    if len(parts) != 1:
        raise ConfigError(f"{schema!r} isn't a database name. In MySQL and MariaDB a schema is a database.")
    return parts[0]


class MySqlSide(DatabaseSide):
    """A table or query in MySQL and MariaDB."""

    dialect: Dialect = _DIALECT
    known = FAILURES
    _clock = "SELECT CAST(NOW(6) AS CHAR) AS local_now, CAST(UTC_TIMESTAMP(6) AS CHAR) AS utc_now"

    def _described(self) -> list[Described]:
        table, query = self.relation.table, self.relation.query
        if query is not None:
            return self._client.describe_query(query)
        assert table is not None  # a relation has a table or a query
        if len(table) > 2:
            raise ConfigError(f"{self.label}: write the table as database.table or table.")
        database = table[0] if len(table) == 2 else None
        schema = _DIALECT.literal(database) if database else "DATABASE()"
        found = self._client.rows(
            f"SELECT {_utf8('c.table_schema', 'table_schema')}, {_utf8('c.table_name', 'table_name')}, "
            f"{_COLUMN_FIELDS} FROM information_schema.columns AS c "
            f"WHERE c.table_schema = {schema} AND c.table_name = {_DIALECT.literal(table[-1])}"
        )
        rows = _exact([tuple(map(_text, row)) for row in found], (database, table[-1]))
        if not rows:
            raise _failure(self.label, Exception(f"Table '{'.'.join(table)}' doesn't exist"))
        rows.sort(key=lambda row: int(row[5]))
        return [(name, native, nullable == "YES") for _, _, name, native, nullable, _ in rows]

    @classmethod
    def schemas(cls, client: SqlClient) -> list[str]:
        rows = client.rows(
            f"SELECT DISTINCT {_utf8('t.table_schema', 'table_schema')} FROM information_schema.tables AS t "
            "WHERE t.table_type IN ('BASE TABLE', 'SYSTEM VERSIONED') "
            "AND t.table_schema NOT IN ('mysql', 'information_schema', 'performance_schema', 'sys')"
        )
        return sorted(str(_text(row[0])) for row in rows)

    @classmethod
    def tables(cls, client: SqlClient, schema: str) -> dict[str, list[Column]]:
        database = _database(client, schema)
        written = _DIALECT.literal(database)
        # The schema is given for both, and HEX keeps the server from joining on it: before MySQL 8 it would then read
        # the columns of every database on the server, which can take many minutes.
        found = client.rows(
            f"SELECT {_utf8('t.table_schema', 'table_schema')}, {_utf8('t.table_name', 'table_name')}, "
            f"{_utf8('c.table_name', 'column_table')}, {_COLUMN_FIELDS} "
            "FROM information_schema.tables AS t JOIN information_schema.columns AS c "
            "ON c.table_name = t.table_name AND HEX(c.table_schema) = HEX(t.table_schema) "
            "WHERE t.table_type IN ('BASE TABLE', 'SYSTEM VERSIONED') "
            f"AND t.table_schema = {written} AND c.table_schema = {written}"
        )
        rows = _exact([tuple(map(_text, row)) for row in found], (database,))
        tables: dict[str, list[Column]] = {}
        for _, table, column_table, name, native, nullable, _ in sorted(rows, key=lambda row: (row[1], int(row[6]))):
            if table == column_table:  # the join can ignore case too
                column = Column(name, _DIALECT.parse_type(native), nullable == "YES")
                tables.setdefault(table, []).append(column)
        return tables

    @classmethod
    def primary_keys(cls, client: SqlClient, schema: str) -> dict[str, list[str]]:
        database = _database(client, schema)
        found = client.rows(
            f"SELECT {_utf8('k.table_schema', 'table_schema')}, {_utf8('k.table_name', 'table_name')}, "
            f"{_utf8('k.column_name', 'column_name')}, k.ordinal_position AS ordinal_position "
            "FROM information_schema.key_column_usage AS k "
            "WHERE k.constraint_name = 'PRIMARY' AND k.referenced_table_name IS NULL "
            f"AND k.table_schema = {_DIALECT.literal(database)}"
        )
        rows = _exact([tuple(map(_text, row)) for row in found], (database,))
        keys: dict[str, list[str]] = {}
        for _, table, column, _ in sorted(rows, key=lambda row: (row[1], int(row[3]))):
            keys.setdefault(table, []).append(column)
        return keys
