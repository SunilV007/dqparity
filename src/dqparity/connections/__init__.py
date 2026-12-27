"""Signs in to connections and opens the two sides of a table check: which way a connection is read."""

from __future__ import annotations

from dataclasses import replace
from typing import Any, Literal

from ..errors import ConfigError, ConnectionFailed, DQParityError, LoginFailed, Unreachable, describe
from ..model import ConnectionSpec, DatabaseType, Settings, Side, SideSpec
from ..platforms import detect, get_spark
from .auth import linked_connection
from .base import DatabaseSide, SqlClient, UnityClient
from .copied import CopiedSide, PowerQuerySide
from .fabric import Fabric, FabricConnection
from .mysql import MySqlClient, MySqlSide
from .pipeline import PipelineClient
from .postgres import PostgresClient, PostgresSide
from .spark_table import SparkSide, spark_tables
from .sqlserver import JdbcClient, OdbcClient, SqlServerSide, find_odbc

__all__ = ["open_client", "open_side", "side_class", "sign_in", "spark_tables"]

# Fabric's names for the connection types dqparity can query itself.
_FABRIC_TYPES: dict[str, DatabaseType] = {
    "SQL": "sqlserver",
    "AzureSqlMI": "sqlserver",
    "AmazonRdsForSqlServer": "sqlserver",
    "PostgreSQL": "postgres",
    "AzurePostgreSQL": "postgres",
    "MySql": "mysql",
    "AzureDatabaseForMySQL": "mysql",
    "MariaDBForPipeline": "mysql",
}
_TYPE_NAMES = {"sqlserver": "SQL Server", "postgres": "PostgreSQL", "mysql": "MySQL"}
_DIRECT_DRIVERS = {"sqlserver": ("odbc", "jdbc"), "postgres": ("psycopg",), "mysql": ("pymysql",)}


def _spark_for(connection: ConnectionSpec, spark: Any, reason: str) -> Any:
    session = get_spark(spark)
    if session is None:
        raise ConfigError(f"{connection.name}: {reason}")
    return session


def side_class(connection: ConnectionSpec) -> type[DatabaseSide]:
    """The side of the connection's kind of database."""
    if connection.type == "sqlserver":
        return SqlServerSide
    if connection.type == "postgres":
        return PostgresSide
    if connection.type == "mysql":
        return MySqlSide
    kind = connection.fabric_type or "this kind of database"
    raise ConfigError(f"{connection.name}: dqparity can't query {kind} itself. It can only be copied.")


def open_client(connection: ConnectionSpec, spark: Any = None) -> SqlClient:
    """Connect to a database the way the connection asks, or the best way available."""
    if connection.driver == "copy":
        raise ConfigError(
            f"{connection.name}: this source is copied to the lakehouse to be checked, so it can't be queried directly."
        )
    if connection.unity_connection:
        session = _spark_for(connection, spark, "unity_connection needs a Spark session. Run this on Databricks.")
        return UnityClient(connection, session, side_class(connection).known)
    if connection.driver == "pipeline":
        return PipelineClient(connection, side_class(connection).known)
    if connection.type == "postgres":
        return PostgresClient(connection)
    if connection.type == "mysql":
        return MySqlClient(connection)
    side_class(connection)  # refuses a database without a dialect
    if connection.driver == "odbc" or (connection.driver == "auto" and find_odbc()):
        return OdbcClient(connection)
    session = _spark_for(
        connection,
        spark,
        "there is no way to connect. Install pyodbc with ODBC Driver 18 for SQL Server, or run with a Spark session.",
    )
    return JdbcClient(connection, session)


def sign_in(connection: ConnectionSpec, spark: Any = None) -> ConnectionSpec:
    """Find a way to read a connection, try it, and return the connection with everything filled in.

    Raises when the connection can't be used.
    """
    if connection.fabric_connection is None:
        _try(connection, spark)
        return connection
    known, own_database, gateway = _looked_up(connection)

    if known.type is not None and not known.database:
        raise ConfigError(
            f"{known.name}: the Fabric connection doesn't name a database. Add database to this connection "
            "in the settings file."
        )
    if known.type is None or connection.driver == "copy":
        note = None
        if connection.driver != "copy":
            note = f"copied to the lakehouse first, because dqparity can't query {known.fabric_type} itself"
        # The first copy shows whether it works.
        return _through_fabric(known, own_database, "copy", note)
    if gateway or connection.driver == "pipeline":
        note = None
        if connection.driver != "pipeline":
            note = "read through a pipeline, because the Fabric connection uses a gateway"
        piped = _through_fabric(known, own_database, "pipeline", note)
        _try(piped, spark)
        return piped
    if connection.driver != "auto" and connection.driver not in _DIRECT_DRIVERS[known.type]:
        raise ConfigError(
            f"{known.name}: driver {connection.driver} can't read {_TYPE_NAMES[known.type]}. "
            "Remove driver, or set it to pipeline."
        )
    return _direct(known, own_database, spark)


def _through_fabric(
    known: ConnectionSpec, own_database: str, driver: Literal["pipeline", "copy"], note: str | None
) -> ConnectionSpec:
    """The connection for reading through a pipeline, which can choose a database only on SQL Server."""
    if known.type in ("postgres", "mysql") and own_database and known.database != own_database:
        advice = f" Or remove it and write table: {known.database}.<table>." if known.type == "mysql" else ""
        raise ConfigError(
            f"{known.name}: a pipeline can only read the Fabric connection's own database, {own_database}, and the "
            f"settings name {known.database}. Remove database, or use a connection to {known.database}.{advice}"
        )
    return replace(known, driver=driver, note=note)


def _looked_up(connection: ConnectionSpec) -> tuple[ConnectionSpec, str, bool]:
    """The connection with what Fabric says about it, its own database, and whether it goes through a gateway."""
    if detect().name != "fabric":
        raise ConfigError(
            f"{connection.name}: fabric_connection only works in a Fabric notebook. Give server and database "
            "instead, or on Databricks a unity_connection."
        )
    wanted, auth = connection.fabric_connection, connection.auth
    assert wanted is not None
    try:
        try:
            found: FabricConnection = Fabric().connection(wanted)
        except ConfigError:
            # The Connections pane of a notebook shows another ID, which only that notebook can use.
            behind = linked_connection(wanted)
            if behind is None:
                raise
            found, auth = Fabric().connection(behind), {"fabric_connection": wanted}
    except (ConfigError, ConnectionFailed) as error:
        kind = ConfigError if isinstance(error, ConfigError) else ConnectionFailed
        raise kind(f"{connection.name}: {error}") from None
    server, port, database = _address(found.path)
    known = replace(
        connection,
        fabric_connection=found.id,
        auth=auth,
        fabric_type=found.type,
        type=_FABRIC_TYPES.get(found.type),
        server=server,
        port=port,
        database=connection.database or database,
    )
    return known, database, found.gateway


def _address(path: str) -> tuple[str, int | None, str]:
    """Server, port and database from a connection's path, such as "host:port;database" or "host\\instance"."""
    server, _, database = path.partition(";")
    server = server.strip()
    if server.lower().startswith("tcp:"):
        server = server[4:]
    for separator in (",", ":"):
        host, found, port = server.rpartition(separator)
        # More than one colon is an IPv6 address without a port.
        if found and port.strip().isdecimal() and (separator == "," or host.count(":") == 0 or host.endswith("]")):
            return host.strip().strip("[]"), int(port), database.strip()
    return server, None, database.strip()


def _try(connection: ConnectionSpec, spark: Any) -> None:
    """Connect, ask for one row and close."""
    client = open_client(connection, spark)
    try:
        client.rows("SELECT 1 AS n")
    finally:
        client.close()


def _direct(known: ConnectionSpec, own_database: str, spark: Any) -> ConnectionSpec:
    """Connect from the notebook with the connection's sign-in; with driver auto, else use a pipeline."""
    # "entra" is the default: the connection wasn't found by a notebook's own ID, so its usual one is tried.
    direct = replace(known, auth={"fabric_connection": known.fabric_connection}) if known.auth == "entra" else known
    try:
        _try(direct, spark)
        return direct
    except LoginFailed as error:
        # No other way is tried: it would send the same password again.
        raise LoginFailed(f"{error} To sign in the way the load does, set driver: pipeline.") from None
    except (ConfigError, Unreachable) as error:
        if known.driver != "auto":
            raise
        reason = str(error)
    short = reason.removeprefix(f"{known.name}: ")
    note = (
        f"read through a pipeline, because the notebook can't connect by itself ({short}). "
        "Set driver: pipeline to skip the attempt"
    )
    try:
        piped = _through_fabric(known, own_database, "pipeline", note)
        _try(piped, spark)
    except Exception as error:
        kind = type(error) if isinstance(error, DQParityError) else ConnectionFailed
        text = str(error) if isinstance(error, DQParityError) else f"{known.name}: {describe(error)}"
        raise kind(f"{text} The notebook couldn't connect by itself either: {short}") from None
    return piped


def open_side(side: SideSpec, settings: Settings, spark: Any = None) -> Side:
    """Connect one side of a table: a database through its connection, anything else through Spark."""
    name = side.relation.what
    label = f"{side.connection}: {name}" if side.connection else name
    if side.relation.power_query is not None or side.relation.copy is not None:
        session = get_spark(spark)
        if session is None:
            raise ConfigError(f"{label}: these rows are loaded into the lakehouse with Spark. Run this on Fabric.")
        connection = settings.connections.get(side.connection or "")
        if side.relation.copy is not None:
            return CopiedSide(None, side.relation, label, session)
        return PowerQuerySide(connection, side.relation, label, session)
    if side.connection is None:
        session = get_spark(spark)
        if session is None:
            raise ConfigError(
                f"{name} is read by Spark, and there is no Spark session. Run this in a Fabric or Databricks "
                "notebook, pass spark=, or give this side a connection."
            )
        return SparkSide(session, side.relation, name)
    connection = settings.connections.get(side.connection)
    if connection is None:
        raise ConfigError(f"There is no connection named {side.connection}. Add it under connections.")
    if connection.driver == "copy":
        session = _spark_for(connection, spark, "a copied source needs a Spark session. Run this on Fabric.")
        return CopiedSide(connection, side.relation, label, session)
    return side_class(connection)(open_client(connection, spark), side.relation, label)
