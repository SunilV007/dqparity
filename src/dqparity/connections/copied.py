"""Sources that are loaded into a temporary table of the lakehouse, to be checked there."""

from __future__ import annotations

import hashlib
import json
import re
import uuid
import warnings
from collections.abc import Mapping
from dataclasses import replace
from typing import Any

from ..errors import ConfigError, ConnectionFailed, engine_message, mask_values, pipeline_message
from ..model import Column, ConnectionSpec, Relation
from .fabric import Fabric
from .pipeline import PipelineError, lakehouse_service, shared_runs, source_settings
from .spark_table import SparkSide

_PREFIX = "dqparity_copy_"
_ONELAKE = "onelake.dfs.fabric.microsoft.com"
# A name the database may get unquoted, so that it applies its own upper or lower case.
_PLAIN_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_$#]*")
_METADATA = "PQ Arrow Metadata"  # Power Query's own column, which also carries the error of a failed query
_METADATA_KEPT = "dqparity_pq_metadata"
# Types whose query is not SQL: a condition can't be wrapped around it.
_KQL = ("AzureDataExplorer", "Kusto")
_NO_TABLES = {
    "Salesforce": "SOQL",
    "SalesforceServiceCloud": "SOQL",
    "Dynamics365": "FetchXML",
    "DynamicsCrm": "FetchXML",
}
_UNSUPPORTED = re.compile(r"column name (.+?), interim data type (\w+)")
# The copy doesn't say which calendar its dates are in, so Spark 3.5 refuses old ones. It is the Gregorian one.
_REBASE = ("spark.sql.parquet.datetimeRebaseModeInRead", "spark.sql.parquet.int96RebaseModeInRead")


def _name_part(connection: ConnectionSpec, part: str) -> str:
    if _PLAIN_NAME.fullmatch(part):
        return part
    if connection.fabric_type == "GoogleBigQuery":
        return "`" + part.replace("\\", "\\\\").replace("`", "\\`") + "`"
    # MySQL and MariaDB read double quotes as text.
    mark = "`" if connection.type == "mysql" else '"'
    return mark + part.replace(mark, mark * 2) + mark


def _source_query(connection: ConnectionSpec, relation: Relation) -> str:
    """The query in the source's own language whose rows are copied."""
    kind = connection.fabric_type or ""
    if relation.filter and (kind in _KQL or kind in _NO_TABLES):
        raise ConfigError(f"{connection.name}: filter isn't used for {kind}. Put the condition into query.")
    if relation.query is not None:
        if kind == "CosmosDB":
            raise ConfigError(f"{connection.name}: give table, the container's name, and filter if needed, not query.")
        if not relation.filter:
            return relation.query
        # The line breaks keep a trailing "--" comment from swallowing what follows.
        return f"SELECT * FROM ({relation.query}\n) q WHERE ({relation.filter}\n)"
    assert relation.table is not None
    if kind in _NO_TABLES:
        raise ConfigError(
            f"{connection.name}: {_NO_TABLES[kind]} has no SELECT *. Give query: instead of table:, naming the fields."
        )
    if kind in _KQL:
        name = relation.table[-1]
        return name if _PLAIN_NAME.fullmatch(name) else "['" + name.replace("'", "\\'") + "']"
    name = "c" if kind == "CosmosDB" else ".".join(_name_part(connection, part) for part in relation.table)
    return f"SELECT * FROM {name} WHERE {relation.filter}" if relation.filter else f"SELECT * FROM {name}"


def _literal_settings(value: Any) -> Any:
    """Settings as they were filled in, so that the pipeline doesn't read an "@" in them as an expression."""
    if isinstance(value, Mapping):
        return {key: _literal_settings(item) for key, item in value.items()}
    if isinstance(value, list | tuple):
        return [_literal_settings(item) for item in value]
    if isinstance(value, str):
        value = value.replace("@{", "@@{")
        return "@" + value if value.startswith("@") and not value.startswith("@@{") else value
    return value


def _copy_activity(source: Mapping[str, Any], staged: bool, translator: Any = None) -> dict[str, Any]:
    """A Copy that writes the rows of the item's query into the item's table."""
    sink = {
        "type": "LakehouseTableSink",
        "tableActionOption": "OverwriteSchema",
        # Without a schema the table goes to dbo in a lakehouse with schemas, and to Tables in one without.
        "datasetSettings": {
            "annotations": [],
            "type": "LakehouseTable",
            "schema": [],
            "typeProperties": {"table": {"value": "@item().table", "type": "Expression"}},
            "linkedService": lakehouse_service("Tables"),
        },
    }
    mapping = {"translator": translator} if translator else {}
    return {
        "name": "Copy rows",
        "type": "Copy",
        "dependsOn": [],
        "policy": {
            "timeout": "0.02:00:00",
            "retry": 0,
            "retryIntervalInSeconds": 30,
            "secureOutput": False,
            "secureInput": False,
        },
        "typeProperties": {"source": dict(source), "sink": sink, "enableStaging": staged, **mapping},
    }


def _own_session(spark: Any) -> Any:
    """A session that can read the copy's old dates, so that the caller's settings stay as they are."""
    session = spark.newSession()
    for setting in _REBASE:
        session.conf.set(setting, "CORRECTED")
    return session


def _copy_failure(label: str, error: PipelineError) -> ConnectionFailed:
    said = mask_values(engine_message(Exception(pipeline_message(str(error)))))
    unsupported = _UNSUPPORTED.search(said)
    if unsupported:
        advice = (
            f"The copy can't write the column {unsupported[1]}, whose type it reads as {unsupported[2]}. "
            "Use a query that converts it to text or leaves it out."
        )
    elif "duplicate column" in said.lower():
        advice = "Two columns have the same name when upper and lower case are ignored. Rename one in a query."
    else:
        advice = (
            "Check the table name and the filter or query, which have to be in the source's own SQL, "
            "and that the connection's account can read the data."
        )
    return ConnectionFailed(
        f"{label}: the rows couldn't be copied to the lakehouse. {advice} The pipeline said: {said}"
    )


class _TemporarySide(SparkSide):
    """Rows in a temporary table of the lakehouse, which closing drops."""

    def __init__(self, relation: Relation, label: str, spark: Any) -> None:
        self._name = _PREFIX + uuid.uuid4().hex
        self._paths: tuple[str, ...] = ()
        self._spark = _own_session(spark)
        self.label = label
        self.version = None  # the source has none
        # The source's own filter is part of what is copied; this one is Spark's and is applied to the copy.
        self._filter = relation.filter if relation.copy is not None or relation.power_query is not None else None

    def _read(self, path: str) -> None:
        self.relation = Relation(table=("delta", path), filter=self._filter)

    def columns(self) -> list[Column]:
        # A copy keeps no text lengths, and stores every time with 6 decimals.
        return [replace(column, type=replace(column.type, widened=True)) for column in super().columns()]

    def close(self) -> None:
        """Drop the copy. Only this side's own table is ever touched."""
        import notebookutils

        try:
            for path in self._paths:
                if notebookutils.fs.exists(path):
                    notebookutils.fs.rm(path, True)
        except Exception as error:
            warnings.warn(
                f"{self.label}: couldn't drop the temporary table {self._name}. Delete it in the lakehouse. "
                f"({type(error).__name__})",
                stacklevel=2,
            )


def _onelake(fabric: Fabric, folder: str) -> str:
    return f"abfss://{fabric.lakehouse_workspace}@{_ONELAKE}/{fabric.lakehouse}/{folder}"


class CopiedSide(_TemporarySide):
    """A source that a pipeline's Copy writes into a temporary table.

    Either a table or query of a connection, or the source part of a Copy activity as Fabric wrote it.
    """

    def __init__(self, connection: ConnectionSpec | None, relation: Relation, label: str, spark: Any) -> None:
        super().__init__(relation, label, spark)
        item = {"table": self._name}
        if relation.copy is not None:
            settings = _literal_settings(relation.copy)
            activity = _copy_activity(
                settings["source"], bool(settings.get("enableStaging")), settings.get("translator")
            )
            # Each source needs a pipeline of its own; the same source finds its pipeline again.
            mark = hashlib.sha256(json.dumps(settings, sort_keys=True).encode()).hexdigest()[:12]
            runs = shared_runs(f"dqparity_copy_of_{mark}", activity)
        else:
            assert connection is not None
            source = source_settings(connection)
            # The database goes with each item: two settings entries can name one connection with different databases.
            properties = source["datasetSettings"]["typeProperties"]
            database = properties.get("database")
            if database:
                properties["database"] = {"value": "@item().database", "type": "Expression"}
                item["database"] = database
            if connection.fabric_type == "CosmosDB":
                if relation.table is not None:
                    item["collection"] = relation.table[-1]
                properties["collectionName"] = {"value": "@item().collection", "type": "Expression"}
            staged = connection.fabric_type == "Snowflake"
            if staged:  # not tested: Snowflake unloads its rows through staging
                source["exportSettings"] = {"type": "SnowflakeExportCopyCommand"}
            item["sql"] = _source_query(connection, relation)
            name = f"dqparity_copy_{str(connection.fabric_connection)[:8]}"
            runs = shared_runs(name, _copy_activity(source, staged))

        tables = _onelake(runs.fabric, "Tables")
        # Where the table is in a lakehouse without schemas and in one with them.
        self._paths = (f"{tables}/{self._name}", f"{tables}/dbo/{self._name}")
        try:
            try:
                runs.run(item, self._name)
            except PipelineError as error:
                raise _copy_failure(label, error) from None
            self._read(self._written_path())
            if relation.query is not None and any(not column.name for column in self.columns()):
                raise ConfigError(f"{label}: a column of the query has no name. Give every column an alias.")
        except BaseException:
            self.close()
            raise

    def _written_path(self) -> str:
        import notebookutils

        for path in self._paths:
            if notebookutils.fs.exists(path):
                return path
        raise ConnectionFailed(f"{self.label}: the copy ended without writing its table. Run again.")


def _power_query_error(label: str, said: str) -> ConnectionFailed:
    return ConnectionFailed(
        f"{label}: Power Query couldn't run the query. Check the M expression and the connection. A query may run "
        f"for at most 230 seconds, 180 through a gateway. Power Query said: {mask_values(said)}"
    )


class PowerQuerySide(_TemporarySide):
    """The rows of a Power Query expression, written to a temporary table at once: the source is read only once."""

    def __init__(self, connection: ConnectionSpec | None, relation: Relation, label: str, spark: Any) -> None:
        super().__init__(relation, label, spark)
        import notebookutils

        powerquery = getattr(notebookutils, "powerquery", None)
        if powerquery is None:
            raise ConfigError(
                f"{label}: this runtime has no Power Query for notebooks. Run it on a current Fabric Runtime."
            )
        fabric = Fabric()
        if not fabric.lakehouse:
            raise ConfigError(f"{label}: power_query needs a default lakehouse. Attach one and run again.")
        path = _onelake(fabric, f"Files/dqparity/{self._name}")
        self._paths = (path,)
        used = connection.fabric_connection if connection else None
        try:
            try:
                frame = powerquery.executeQuery("dqparity", relation.power_query, used)
                if frame.columns == [_METADATA]:  # how a query that failed comes back
                    row = frame.first()
                    raise _power_query_error(label, _error_text(row[0] if row else None))
                if _METADATA in frame.columns:
                    frame = frame.withColumnRenamed(_METADATA, _METADATA_KEPT)
                frame.write.format("delta").option("delta.columnMapping.mode", "name").save(path)
            except ConnectionFailed:
                raise
            except Exception as error:
                raise _power_query_error(label, engine_message(error)) from None
            self._read(path)
            self._refuse_errors(path)
        except BaseException:
            self.close()
            raise

    def _refuse_errors(self, path: str) -> None:
        """A query can also fail after some rows."""
        kept = self._spark.read.format("delta").load(path)
        if _METADATA_KEPT in kept.columns:
            row = kept.where(f"{_METADATA_KEPT} LIKE '%\"Error\"%'").select(_METADATA_KEPT).first()
            if row:
                raise _power_query_error(self.label, _error_text(row[0]))

    def columns(self) -> list[Column]:
        found = []
        for column in super().columns():
            if column.name == _METADATA_KEPT:
                continue
            kind = replace(column.type, untyped=True)
            if kind.native.startswith("decimal(38,"):  # how every Currency arrives: says nothing about the source
                kind = replace(kind, whole_max=None)
            found.append(replace(column, type=kind))
        return found


def _error_text(metadata: Any) -> str:
    try:
        return str(json.loads(metadata)["Error"])
    except (TypeError, ValueError, KeyError):
        return str(metadata or "nothing")


def query_rows(connection: ConnectionSpec, sql: str, label: str, spark: Any) -> list[tuple[Any, ...]]:
    """The rows of a query in the source's own SQL, copied to the lakehouse, read and dropped again."""
    side = CopiedSide(connection, Relation(query=sql), label, spark)
    try:
        return side.rows(f"SELECT * FROM {side._source()}")
    finally:
        side.close()
