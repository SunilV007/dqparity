"""PostgreSQL: the client and the side."""

from __future__ import annotations

import contextlib
import os
import re
import threading
import time
from collections.abc import Callable, Sequence
from typing import Any

from ..config import split_name
from ..dialects.base import Dialect
from ..dialects.postgres import PostgresSql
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

_DIALECT = PostgresSql()
_PORT = 5432
_OLDEST = 12
# Where Linux distributions keep the public certificate authorities. The driver's own OpenSSL doesn't look there.
_CA_BUNDLES = ("/etc/ssl/certs/ca-certificates.crt", "/etc/pki/tls/certs/ca-bundle.crt")
_PART = 1000  # rows taken from the server at a time
# Can't exist. libpq checks the authority even with "require" when it finds a list, such as ~/.postgresql/root.crt.
_NO_AUTHORITIES = os.path.join(os.devnull, "none")

_REFUSED = (
    r"password authentication failed|no password supplied|authentication failed for user|role .* does not exist"
    r"|is not permitted to log in"
)
_HOST_RULES = r"no pg_hba\.conf entry|pg_hba\.conf rejects"
_BUSY = (
    r"too many clients|remaining connection slots|too many connections for"
    r"|database system is (starting up|not yet accepting|not accepting|in recovery)|is not yet accepting connections"
)
_CLOSED = r"closed the connection|closed unexpectedly|Connection refused"
_TIMED_OUT = r"timeout expired|timed out"

# The first pattern found in the server's message decides what to tell the user. They match the server's own words,
# which also arrive through other drivers and Fabric pipelines.
FAILURES: tuple[Failure, ...] = (
    Failure(_REFUSED, "Login failed. Check the user name and password.", LoginFailed),
    Failure(
        _HOST_RULES,
        "The server's host rules (pg_hba.conf) refused the connection. Ask for this address and user to be allowed, "
        "with the encryption this connection uses.",
        Unreachable,
    ),
    Failure(r'database ".*" does not exist', "The database wasn't found. Check its name."),
    Failure(r"permission denied for database", "This user may not connect to the database. Ask for CONNECT on it."),
    Failure(
        r"server does not support SSL",
        "The server doesn't offer TLS. Turn TLS on at the server, or set encrypt: false if the network is trusted.",
        Unreachable,
    ),
    Failure(
        r"SSL SYSCALL|server closed the connection|closed unexpectedly|the connection is (closed|lost)"
        r"|consuming input failed|terminating connection",
        "The connection to the server was lost. Run again.",
        Unreachable,
    ),
    Failure(
        r"does not match host name",
        "The server's certificate is trusted, but it isn't for this server name. Use the name that is in the "
        "certificate, or set ca_file to the authority that signed it (keep it if it is set) and add "
        "trust_server_certificate: true. The authority is then still checked, the name isn't.",
        Unreachable,
    ),
    Failure(
        r"SSL error|certificate verify failed|server certificate for|root certificate file|remote certificate",
        "The server's TLS certificate isn't trusted. Set ca_file to the certificate of the authority that signed it "
        "and use the server name that is in the certificate, or set trust_server_certificate: true to skip the check.",
        Unreachable,
    ),
    Failure(
        r"permission denied for (table|view|materialized view|schema|relation|foreign table|function|sequence)",
        "This user isn't allowed to read it. Ask for SELECT on the table and USAGE on its schema.",
    ),
    Failure(
        r'(relation|schema) ".*" does not exist',
        "The table wasn't found. Check the schema and table name, including capitals.",
    ),
    Failure(
        r"column .* does not exist",
        "A column wasn't found. Check the names in the query and filter. Names with capitals need double quotes.",
    ),
    Failure(
        r"too many clients|remaining connection slots|too many connections for",
        "The server has no free connection. Run again later, or check fewer tables at a time.",
    ),
    Failure(
        r"database system is|is not yet accepting connections",
        "The server isn't accepting connections at the moment. Run again in a few minutes.",
        Unreachable,
    ),
    Failure(
        r"lock timeout",
        "Timed out waiting for a lock because something is changing the table. Run again when it has finished.",
    ),
    Failure(
        r"statement timeout",
        "The server stopped the query because it ran too long. Raise statement_timeout for this user, "
        "or check less at a time.",
    ),
    Failure(
        r"character too large for encoding|has no equivalent in encoding|encoding conversion",
        "dqparity needs a PostgreSQL database with UTF8 encoding.",
    ),
    Failure(
        r"Connection refused|timeout expired|timed out|could not translate host name|failed to resolve host"
        r"|No route to host|Network is unreachable|Name or service not known|Connection reset",
        "Couldn't reach the server. Check the server name, port, firewall and network.",
        Unreachable,
    ),
)


def _failure(connection: str, error: BaseException, secrets: Sequence[str] = ()) -> ConnectionFailed:
    # The driver's full text also has details and a copy of the query, which must not decide what kind of error it is.
    primary = getattr(getattr(error, "diag", None), "message_primary", None)
    found = failure(connection, Exception(primary) if primary else error, FAILURES, secrets)
    code = getattr(error, "sqlstate", None)
    return type(found)(f"{found} ({code})") if code else found


def _is_temporary(error: Exception) -> bool:
    """Whether connecting again can help. A refused password is never sent a second time."""
    # A time-out has already taken LOGIN_TIMEOUT, even when another address of the server refused at once.
    message = str(error)
    if re.search(f"{_REFUSED}|{_HOST_RULES}|{_TIMED_OUT}", message, re.IGNORECASE):
        return False
    return re.search(f"{_BUSY}|{_CLOSED}", message, re.IGNORECASE) is not None


def _check_server(connection: str, version: int, encoding: str) -> None:
    if version < _OLDEST * 10000:
        raise ConfigError(f"{connection}: dqparity needs PostgreSQL {_OLDEST} or later, and this server is older.")
    if encoding != "UTF8":
        raise ConfigError(f"{connection}: dqparity needs a database with UTF8 encoding, and this one uses {encoding}.")


def _tls(spec: ConnectionSpec) -> dict[str, str]:
    """How the connection is encrypted, in libpq's words.

    trust_server_certificate leaves the certificate unchecked. With ca_file only its name is left unchecked.
    """
    if not spec.encrypt:
        return {"sslmode": "disable"}
    if spec.ca_file:
        bundle = str(local_path(spec.ca_file))
        if not os.path.isfile(bundle):
            raise ConfigError(f"{spec.name}: there is no file at ca_file ({spec.ca_file}). Check the path.")
        return {"sslmode": "verify-ca" if spec.trust_server_certificate else "verify-full", "sslrootcert": bundle}
    if spec.trust_server_certificate:
        return {"sslmode": "require", "sslrootcert": _NO_AUTHORITIES}
    bundle = next((path for path in _CA_BUNDLES if os.path.isfile(path)), "") or _certifi(spec)
    return {"sslmode": "verify-full", "sslrootcert": bundle}


def _certifi(spec: ConnectionSpec) -> str:
    try:
        import certifi
    except ImportError:
        raise ConfigError(
            f"{spec.name}: no list of certificate authorities was found. Install certifi or set ca_file."
        ) from None
    return certifi.where()


class PostgresClient:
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
        try:
            self._prepare()
        except ConnectionFailed:
            self.close()
            raise

    def _connect(self, spec: ConnectionSpec, retry_waits: Sequence[float], sleep: Callable[[float], None]) -> Any:
        try:
            import psycopg
        except ImportError:
            raise ConfigError(
                f'{spec.name}: the PostgreSQL driver is not installed. Run %pip install "psycopg[binary]" '
                "or add it to the environment."
            ) from None
        if not spec.server or not spec.database:
            raise ConfigError(f"{spec.name}: a PostgreSQL connection needs server and database.")
        check_server_exists(self._name, spec.server)  # before any secret is asked for
        tls = _tls(spec)
        login = sql_login(spec.auth)
        if login is None:
            raise ConfigError(
                f"{spec.name}: PostgreSQL signs in with a user name and password. Set auth to {{user, password}} "
                "or to a fabric_connection that stores them."
            )
        user, password = login
        self._secrets = (password,)
        settings: dict[str, Any] = {
            "host": spec.server,
            "port": spec.port or _PORT,
            "dbname": spec.database,
            "user": user,
            "password": password,
            "connect_timeout": LOGIN_TIMEOUT,
            "application_name": "dqparity",
            "gssencmode": "disable",  # it could take the place of TLS
            "client_encoding": "utf8",
            "autocommit": True,
            **tls,
        }
        try:
            return connect_patiently(lambda: psycopg.connect(**settings), _is_temporary, retry_waits, sleep)
        except Exception as error:
            raise _failure(self._name, error, self._secrets) from None

    def _prepare(self) -> None:
        """Start the one read-only transaction that all queries of this connection run in."""
        try:
            with self._connection.cursor() as cursor:
                cursor.execute("SET lock_timeout = '30s'")
                # Spark can take a long time between two queries, and the snapshot must survive it.
                cursor.execute("SET idle_in_transaction_session_timeout = 0")
                cursor.execute("BEGIN ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        except Exception as error:
            raise _failure(self._name, error, self._secrets) from None

    def _execute(self, sql: str, read: Callable[[Any, Any], Any]) -> Any:
        """Run one query in a savepoint, so that a failed one doesn't end the transaction and its snapshot."""
        with self._lock:
            try:
                import psycopg

                size = _PART if psycopg.capabilities.has_stream_chunked() else 1
                with self._connection.transaction(), self._connection.cursor() as cursor:
                    # stream() uses the protocol that takes one statement only, which execute() doesn't.
                    return read(cursor, cursor.stream(sql, size=size))
            except Exception as error:
                raise _failure(self._name, error, self._secrets) from None

    def rows(self, sql: str) -> list[tuple[Any, ...]]:
        return self._execute(sql, lambda cursor, rows: [tuple(row) for row in rows])

    def describe_query(self, sql: str) -> list[Described]:
        def columns(cursor: Any, rows: Any) -> list[tuple[str, int, int]]:
            list(rows)
            result = cursor.pgresult
            return [(column.name, column.type_code, result.fmod(i)) for i, column in enumerate(cursor.description)]

        # The join answers with one row of NULLs without running the query, and a result without rows would
        # come without its columns.
        found = self._execute(
            f"SELECT q.* FROM (SELECT 1 AS n) AS one LEFT JOIN (\n{sql}\n) AS q ON FALSE",
            columns,
        )
        if not found:
            return []
        values = ", ".join(f"({i}, {int(oid)}::oid, {int(modifier)})" for i, (_, oid, modifier) in enumerate(found))
        names = self.rows(
            "SELECT v.position AS position, CASE WHEN t.typtype = 'e' THEN 'enum' "
            "ELSE pg_catalog.format_type(t.oid, v.modifier) END AS type_name, "
            "current_setting('server_version_num')::int AS version_number, "
            "current_setting('server_encoding') AS encoding "
            f"FROM (VALUES {values}) AS v(position, type_oid, modifier) "
            "JOIN pg_catalog.pg_type AS t ON t.oid = v.type_oid"
        )
        _check_server(self._name, names[0][2], names[0][3])
        return [(found[position][0], native, True) for position, native, _, _ in sorted(names)]

    def close(self) -> None:
        # A connection that already dropped has nothing left to release, and closing mustn't hide a result.
        with contextlib.suppress(Exception):
            self._connection.rollback()
        with contextlib.suppress(Exception):
            self._connection.close()


def _columns(client: SqlClient, label: str, condition: str) -> list[tuple[str, str, str, bool]]:
    """Table, column, type and nullability of every column of the relations that meet the condition."""
    # A domain is passed on as the type it is built on, which can itself be a domain.
    rows = client.rows(
        "SELECT c.relname AS table_name, CAST(a.attnum AS int) AS column_number, a.attname AS column_name, "
        "CASE WHEN COALESCE(b2.typtype, b1.typtype, t.typtype) = 'e' THEN 'enum' ELSE pg_catalog.format_type("
        "COALESCE(b2.oid, b1.oid, t.oid), CASE WHEN b2.oid IS NOT NULL THEN b1.typtypmod "
        "WHEN b1.oid IS NOT NULL THEN t.typtypmod ELSE a.atttypmod END) END AS type_name, "
        "CASE WHEN a.attnotnull THEN 1 ELSE 0 END AS not_null, "
        "current_setting('server_version_num')::int AS version_number, "
        "current_setting('server_encoding') AS encoding "
        "FROM pg_catalog.pg_attribute AS a "
        "JOIN pg_catalog.pg_class AS c ON c.oid = a.attrelid "
        "JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace "
        "JOIN pg_catalog.pg_type AS t ON t.oid = a.atttypid "
        "LEFT JOIN pg_catalog.pg_type AS b1 ON b1.oid = t.typbasetype "
        "LEFT JOIN pg_catalog.pg_type AS b2 ON b2.oid = b1.typbasetype "
        f"WHERE a.attnum > 0 AND NOT a.attisdropped AND {condition}"
    )
    if rows:
        _check_server(label, rows[0][5], rows[0][6])
    return [
        (table, name, native, not not_null)
        for table, _, name, native, not_null, _, _ in sorted(rows, key=lambda row: (row[0], row[1]))
    ]


def _schema_name(schema: str) -> str:
    """The schema as a constant. A database can't be named with it, because a connection reads only one."""
    parts = split_name(schema)
    if len(parts) != 1:
        raise ConfigError(f"{schema!r}: give the schema's name only. The connection says which database.")
    return _DIALECT.literal(parts[0])


class PostgresSide(DatabaseSide):
    """A table or query in PostgreSQL."""

    dialect: Dialect = _DIALECT
    known = FAILURES
    _clock = (
        "SELECT to_char(clock_timestamp()::timestamp, 'YYYY-MM-DD\"T\"HH24:MI:SS.US') AS local_time, "
        "to_char(clock_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.US') AS utc_time"
    )

    @classmethod
    def schemas(cls, client: SqlClient) -> list[str]:
        rows = client.rows(
            "SELECT DISTINCT CAST(n.nspname AS text) AS schema_name FROM pg_catalog.pg_class AS c "
            "JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace "
            "WHERE c.relkind IN ('r', 'p', 'f') AND n.nspname <> 'information_schema' "
            "AND n.nspname NOT LIKE 'pg!_%' ESCAPE '!'"
        )
        return sorted(row[0] for row in rows)

    @classmethod
    def tables(cls, client: SqlClient, schema: str) -> dict[str, list[Column]]:
        """Every table in a schema with its columns, read in one query. Partitions belong to their table."""
        found = _columns(
            client,
            schema,
            f"n.nspname = {_schema_name(schema)} AND c.relkind IN ('r', 'p', 'f') AND NOT c.relispartition",
        )
        tables: dict[str, list[Column]] = {}
        for table, name, native, nullable in found:
            tables.setdefault(table, []).append(Column(name, _DIALECT.parse_type(native), nullable))
        return tables

    @classmethod
    def primary_keys(cls, client: SqlClient, schema: str) -> dict[str, list[str]]:
        """Primary key columns, in key order, of every table in a schema that has one, read in one query."""
        rows = client.rows(
            "SELECT c.relname AS table_name, CAST(k.position AS int) AS position, a.attname AS column_name "
            "FROM pg_catalog.pg_index AS i "
            "JOIN pg_catalog.pg_class AS c ON c.oid = i.indrelid "
            "JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace "
            "CROSS JOIN LATERAL unnest(i.indkey) WITH ORDINALITY AS k(attnum, position) "
            "JOIN pg_catalog.pg_attribute AS a ON a.attrelid = c.oid AND a.attnum = k.attnum "
            # The index also lists the columns it only carries along (INCLUDE), after those of the key.
            "WHERE i.indisprimary AND k.position <= i.indnkeyatts AND NOT c.relispartition "
            f"AND n.nspname = {_schema_name(schema)}"
        )
        keys: dict[str, list[str]] = {}
        for table, _, column in sorted(rows):
            keys.setdefault(table, []).append(column)
        return keys

    def _described(self) -> list[Described]:
        table, query = self.relation.table, self.relation.query
        if not table:
            assert query is not None  # a relation has a table or a query
            return self._client.describe_query(query)
        name = ".".join(_DIALECT.quote(part) for part in table)
        # Without a schema, to_regclass looks the name up in the search path, as a query would.
        found = _columns(
            self._client,
            self.label,
            f"c.oid = pg_catalog.to_regclass({_DIALECT.literal(name)}) AND c.relkind IN ('r', 'p', 'v', 'm', 'f')",
        )
        if not found:
            raise _failure(self.label, Exception(f'relation "{".".join(table)}" does not exist'))
        return [(column, native, nullable) for _, column, native, nullable in found]
