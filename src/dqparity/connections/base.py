"""What every kind of database connection shares."""

from __future__ import annotations

import re
import socket
import time
from collections.abc import Callable, Sequence
from datetime import datetime, timedelta, timezone
from typing import Any, NamedTuple, Protocol, TypeVar

from ..dialects.base import Dialect
from ..dialects.spark import SparkSql
from ..errors import ConfigError, ConnectionFailed, engine_message, mask_values
from ..model import Column, ConnectionSpec, Relation

LOGIN_TIMEOUT = 30
# A paused serverless database needs up to a minute to wake, so the waits add up to about that.
RETRY_WAITS = (2.0, 4.0, 8.0, 16.0, 32.0)
# A sleeping database refuses at once. A server that can't be reached takes a login timeout each time.
_LONGEST_RETRY = 90.0
_SECRET_SETTING = re.compile(r"(?i)\b(pwd|password|accesstoken)\s*=\s*(\{(?:\}\}|[^}])*\}|[^;\s]*)")
_Opened = TypeVar("_Opened")

Described = tuple[str, str, bool]  # name, native type and nullability of a column


class SqlClient(Protocol):
    """A way to run queries on one database."""

    def rows(self, sql: str) -> list[tuple[Any, ...]]: ...

    def describe_query(self, sql: str) -> list[Described]:
        """The columns the query returns."""
        ...

    def close(self) -> None: ...


class Failure(NamedTuple):
    """What to tell the user when the engine's message matches the pattern."""

    pattern: str
    text: str
    kind: type[ConnectionFailed] = ConnectionFailed


def failure(
    connection: str, error: BaseException, known: Sequence[Failure], secrets: Sequence[str] = ()
) -> ConnectionFailed:
    """The error to raise for a database error, showing neither secrets nor row values.

    The first pattern found in the engine's message decides what to tell the user.
    """
    # The raw text decides which failure it is: cleaning it may drop the numbers that tell.
    raw = str(error)
    found = next(
        (item for item in known if re.search(item.pattern, raw, re.IGNORECASE)),
        Failure("", "The database reported an error."),
    )
    message = engine_message(error)
    for secret in filter(None, secrets):
        message = message.replace(secret, "***")
    message = mask_values(_SECRET_SETTING.sub(r"\1=***", message))
    return found.kind(f"{connection}: {found.text} The server said: {message}")


def connect_patiently(
    connect: Callable[[], _Opened],
    is_temporary: Callable[[Exception], bool],
    waits: Sequence[float] = RETRY_WAITS,
    sleep: Callable[[float], None] = time.sleep,
) -> _Opened:
    """Connect, and try again after each wait while the server says that it can't take the connection yet."""
    give_up = time.monotonic() + _LONGEST_RETRY
    for wait in waits:
        try:
            return connect()
        except Exception as error:
            if time.monotonic() > give_up or not is_temporary(error):
                raise
            sleep(wait)
    return connect()


def check_server_exists(connection: str, host: str) -> None:
    """Say at once that a server's name doesn't exist: a driver can take its whole login timeout to say so."""
    # "(local)", "." and IPv6 addresses aren't names to look up.
    if not re.fullmatch(r"\w[\w.-]*", host, re.ASCII):
        return
    try:
        socket.getaddrinfo(host, None)
    except socket.gaierror as error:
        if error.errno in (socket.EAI_NONAME, getattr(socket, "EAI_NODATA", socket.EAI_NONAME)):
            raise ConfigError(
                f"{connection}: No server named {host} can be found from here. Check the name. A server in a private "
                "network can only be reached from a notebook that is connected to that network."
            ) from None
    except (OSError, UnicodeError):
        pass  # the lookup couldn't tell, so the driver gets to try


class SparkClient:
    """Queries that Spark sends to the database. Each runs on its own connection, so there is no snapshot."""

    def __init__(self, spec: ConnectionSpec, spark: Any, known: Sequence[Failure]) -> None:
        self._name = spec.name
        self._spark = spark
        self._known = known

    def _collect(self, frame: Callable[[], Any], secrets: Sequence[str] = ()) -> list[tuple[Any, ...]]:
        try:
            return [tuple(row) for row in frame().collect()]
        except Exception as error:
            raise failure(self._name, error, self._known, secrets) from None

    def describe_query(self, sql: str) -> list[Described]:
        raise ConfigError(
            f"{self._name}: the columns of a query can't be read this way. "
            "Create a view for the query and check the view, or use table and filter."
        )

    def close(self) -> None:
        """Nothing is held open."""


# What Databricks itself can refuse, ahead of what each database is known for.
_UNITY_FAILURES = (
    Failure(
        r"UNRESOLVABLE_TABLE_VALUED_FUNCTION|UNRESOLVED_ROUTINE|remote_query\W+to a table-valued function",
        "This cluster has no remote_query, which unity_connection needs. Use Databricks Runtime 18 LTS or later, or "
        "give server and auth instead of unity_connection.",
    ),
    Failure(
        r"(USE CONNECTION|MANAGE)\W+on connection",
        "You may not use this Unity Catalog connection. Ask its owner for USE CONNECTION on it. A dedicated cluster "
        "also needs MANAGE on it.",
    ),
    Failure(
        r"CONNECTION_NOT_FOUND|connection name \S+ was not found",
        "There is no Unity Catalog connection with this name. Check unity_connection.",
    ),
    Failure(
        r"FAILED_JDBC\.CONNECTION",
        "Databricks couldn't connect to the server of this Unity Catalog connection. A server that offers no encrypted "
        "connections is one cause: read it with server, auth and encrypt: false instead. Otherwise check the host, the "
        "port, the firewall and the user of the connection.",
    ),
)


class UnityClient(SparkClient):
    """Queries through a Unity Catalog connection, which holds the server and the credentials."""

    def __init__(self, spec: ConnectionSpec, spark: Any, known: Sequence[Failure]) -> None:
        super().__init__(spec, spark, (*_UNITY_FAILURES, *known))
        if not spec.unity_connection or not spec.database:
            raise ConfigError(f"{spec.name}: a Unity Catalog connection needs unity_connection and database.")
        self._connection = spec.unity_connection
        self._database = spec.database

    def rows(self, sql: str) -> list[tuple[Any, ...]]:
        quote = SparkSql().literal
        wrapped = (
            f"SELECT * FROM remote_query({quote(self._connection)}, "
            f"database => {quote(self._database)}, query => {quote(sql)})"
        )
        return self._collect(lambda: self._spark.sql(wrapped))


class DatabaseSide:
    """A table or query in a database, read through any client. Each kind of database has a subclass."""

    dialect: Dialect
    known: Sequence[Failure] = ()  # the errors this database is known for
    version: int | None = None
    _clock: str  # a query for the server's local time and UTC, both as ISO text

    def __init__(self, client: SqlClient, relation: Relation, label: str) -> None:
        self._client = client
        self.relation = relation
        self.label = label

    @classmethod
    def schemas(cls, client: SqlClient) -> list[str]:
        """The schemas that hold tables, without the database's own."""
        raise NotImplementedError

    @classmethod
    def tables(cls, client: SqlClient, schema: str) -> dict[str, list[Column]]:
        """Every table in a schema with its columns, read in one query."""
        raise NotImplementedError

    @classmethod
    def primary_keys(cls, client: SqlClient, schema: str) -> dict[str, list[str]]:
        """Primary key columns, in key order, of every table in a schema that has one, read in one query."""
        raise NotImplementedError

    def _described(self) -> list[Described]:
        """The columns of the table or query."""
        raise NotImplementedError

    def columns(self) -> list[Column]:
        return [Column(name, self.dialect.parse_type(native), nullable) for name, native, nullable in self._described()]

    def now(self) -> datetime:
        local, utc = (datetime.fromisoformat(text) for text in self._client.rows(self._clock)[0])
        offset = timedelta(minutes=round((local - utc) / timedelta(minutes=1)))
        return local.replace(tzinfo=timezone(offset))

    def rows(self, sql: str) -> list[tuple[Any, ...]]:
        return self._client.rows(sql)

    def close(self) -> None:
        self._client.close()
