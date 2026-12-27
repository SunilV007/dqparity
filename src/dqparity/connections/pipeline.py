"""Queries that a Fabric pipeline runs through the connection that loads the data."""

from __future__ import annotations

import json
import threading
import time
import uuid
import warnings
from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any

from ..errors import ConfigError, ConnectionFailed, DQParityError, LoginFailed, mask_values, pipeline_message
from ..model import ConnectionSpec
from .base import Described, Failure, failure
from .fabric import Fabric

_WINDOW = 2.0  # seconds during which items that are asked for share a run
_MAX_ITEMS = 20  # the ForEach runs this many at once, so no item of a run waits for another
_MAX_BYTES = 700_000  # of parameters in one run; Fabric refuses a request of 1 MB
_TOO_LARGE = 950_000
_LONGEST_RUN = 3 * 3600.0  # seconds; a Copy gives up after two hours
_AFTER_END = 30.0  # seconds that the list of activity runs may lag behind a run that ended
_POLL_FAILURES = 5  # in a row, before the callers are told
_ENDED = ("Completed", "Failed", "Cancelled", "Deduped")
_ANSWER = "answer.json"


class PipelineError(Exception):
    """A Copy failed. The text is the database's own message, or Fabric's when the database never answered."""


def _expression(value: str) -> dict[str, str]:
    return {"value": value, "type": "Expression"}


def lakehouse_service(root_folder: str) -> dict[str, Any]:
    """The linked service of the default lakehouse, for a sink in "Files" or "Tables".

    The IDs are parameters of the run: notebooks with different lakehouses share one pipeline.
    """
    return {
        "name": "lakehouse",
        "properties": {
            "annotations": [],
            "type": "Lakehouse",
            "typeProperties": {
                "workspaceId": _expression("@pipeline().parameters.workspace"),
                "artifactId": _expression("@pipeline().parameters.lakehouse"),
                "rootFolder": root_folder,
            },
        },
    }


def _definition(activity: Mapping[str, Any]) -> dict[str, Any]:
    each = {
        "name": "Each item",
        "type": "ForEach",
        "dependsOn": [],
        "typeProperties": {
            "items": _expression("@pipeline().parameters.items"),
            "isSequential": False,
            "batchCount": _MAX_ITEMS,
            "activities": [dict(activity)],
        },
    }
    parameters = {"items": {"type": "array"}, "workspace": {"type": "string"}, "lakehouse": {"type": "string"}}
    return {"properties": {"activities": [each], "parameters": parameters, "annotations": []}}


class _Waiter:
    """One caller's item and, in the end, its answer."""

    def __init__(self, item: Mapping[str, str], mark: str) -> None:
        self.item = dict(item)
        self.mark = mark
        self.size = len(json.dumps(self.item))
        self.done = threading.Event()
        self.output: dict[str, Any] = {}
        self.error: BaseException | None = None

    def settle(self, output: dict[str, Any] | None = None, error: BaseException | None = None) -> None:
        if not self.done.is_set():
            self.output, self.error = output or {}, error
            self.done.set()


class PipelineRuns:
    """Runs one Copy for each item. Items that arrive at about the same time share a run."""

    def __init__(
        self,
        fabric: Fabric,
        name: str,
        activity: Mapping[str, Any],
        *,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if not fabric.lakehouse:
            raise ConfigError(
                "Reading through a pipeline needs a default lakehouse. Attach one to the notebook and run again."
            )
        self.fabric = fabric
        self._name = name
        self._definition = _definition(activity)
        self._sleep = sleep
        self._clock = clock
        self._lock = threading.Lock()
        self._pending: list[_Waiter] = []
        self._pipeline_lock = threading.Lock()
        self._pipeline: str | None = None

    def run(self, item: Mapping[str, str], mark: str) -> dict[str, Any]:
        """Wait for this item's Copy and give its output. `mark` is a text that only this item's sink holds."""
        waiter = _Waiter(item, mark)
        if waiter.size > _TOO_LARGE:
            raise ConfigError(
                "A query is too long to send to a pipeline. Check fewer columns or a smaller sample, or use a view."
            )
        with self._lock:
            self._pending.append(waiter)
            first = len(self._pending) == 1
        if first:
            threading.Thread(target=self._collect, daemon=True).start()
        waiter.done.wait()
        if waiter.error is not None:
            raise waiter.error
        return waiter.output

    def _collect(self) -> None:
        """Wait for more items to arrive, then start a run for each load of them."""
        try:
            self._sleep(_WINDOW)
        finally:
            with self._lock:
                waiting, self._pending = self._pending, []
            batch: list[_Waiter] = []
            size = 0
            for waiter in waiting:
                if batch and (len(batch) == _MAX_ITEMS or size + waiter.size > _MAX_BYTES):
                    threading.Thread(target=self._run_batch, args=(batch,), daemon=True).start()
                    batch, size = [], 0
                batch.append(waiter)
                size += waiter.size
            if batch:
                threading.Thread(target=self._run_batch, args=(batch,), daemon=True).start()

    def _run_batch(self, batch: list[_Waiter]) -> None:
        """One run, from its start until every item of it is settled."""
        error: BaseException | None = None
        try:
            self._follow(batch)
        except BaseException as caught:
            error = caught
        finally:
            for waiter in batch:
                # Each caller raises an exception of its own.
                waiter.settle(error=_copy_of(error, self._name))

    def _follow(self, batch: list[_Waiter]) -> None:
        pipeline = self._pipeline_id()
        since = datetime.now(UTC) - timedelta(days=1)
        parameters = {
            "items": [waiter.item for waiter in batch],
            "workspace": self.fabric.lakehouse_workspace,
            "lakehouse": self.fabric.lakehouse,
        }
        try:
            run = self.fabric.start(pipeline, parameters)
        except BaseException:
            self._pipeline = None  # it may have been deleted, so look for it again next time
            raise
        waiting = {waiter.mark: waiter for waiter in batch}
        begun = self._clock()
        ended: float | None = None
        status, why = "", None
        unmatched: list[str] = []
        polls = failures = 0
        while waiting:
            self._sleep(_pause(self._clock() - begun))
            polls += 1
            try:
                unmatched = _settle(self.fabric.activities(run, since), waiting)
                if waiting and (polls % 3 == 0 or unmatched):
                    status, why = self.fabric.run_state(pipeline, run)
                failures = 0
            except DQParityError:
                failures += 1
                if failures == _POLL_FAILURES:
                    raise
            now = self._clock()
            if status in _ENDED:
                if ended is None:
                    ended = now
                elif now - ended >= _AFTER_END:
                    break
            if waiting and now - begun > _LONGEST_RUN:
                raise ConnectionFailed(
                    f"The pipeline {self._name} gave no answer within three hours. Look at its runs in the workspace."
                )
        for waiter in waiting.values():
            waiter.settle(error=self._no_answer(status, why, unmatched))

    def _no_answer(self, status: str, why: str | None, unmatched: list[str]) -> BaseException:
        if unmatched:
            return PipelineError(unmatched[0])
        said = f" Fabric said: {mask_values(pipeline_message(why))}" if why else ""
        if status == "Cancelled":
            return ConnectionFailed(f"The run of the pipeline {self._name} was cancelled. Run again.{said}")
        return ConnectionFailed(
            f"The run of the pipeline {self._name} ended as {status} without an answer. "
            f"Look at the run in the workspace.{said}"
        )

    def _pipeline_id(self) -> str:
        with self._pipeline_lock:
            if self._pipeline is None:
                self._pipeline = self.fabric.pipeline(self._name, self._definition)
            return self._pipeline


def _pause(elapsed: float) -> float:
    """How long to wait before asking again. A Copy takes some 20 seconds, so that is when it pays to ask often."""
    if elapsed < 12:
        return 4.0
    if elapsed < 90:
        return 2.0
    return 5.0 if elapsed < 600 else 15.0


def _settle(activities: list[dict[str, Any]], waiting: dict[str, _Waiter]) -> list[str]:
    """Settle the items whose Copy has ended, and give the errors of failed Copies that name no item."""
    unmatched: list[str] = []
    for activity in activities:
        status = activity.get("status")
        if activity.get("activityType") != "Copy" or status not in ("Succeeded", "Failed", "Cancelled"):
            continue
        sink = (activity.get("input") or {}).get("sink")
        written = json.dumps(sink) if sink else ""
        mark = next((mark for mark in waiting if mark in written), None)
        message = str((activity.get("error") or {}).get("message") or f"The Copy was {str(status).lower()}.")
        if mark is None:
            if not sink and status != "Succeeded":
                unmatched.append(message)
            continue
        waiter = waiting.pop(mark)
        if status == "Succeeded":
            waiter.settle(activity.get("output") or {})
        else:
            waiter.settle(error=PipelineError(message))
    return unmatched


def _copy_of(error: BaseException | None, name: str) -> BaseException:
    if isinstance(error, DQParityError):
        return type(error)(str(error))
    reason = f" ({type(error).__name__}: {mask_values(str(error))[:300]})" if error else ""
    return ConnectionFailed(f"Running the pipeline {name} stopped without an answer. Run again.{reason}")


_shared: dict[tuple[str | None, ...], PipelineRuns] = {}
_shared_lock = threading.Lock()


def shared_runs(name: str, activity: Mapping[str, Any]) -> PipelineRuns:
    """The one `PipelineRuns` of a pipeline in this notebook, so that all tables share its runs."""
    fabric = Fabric()
    key = (fabric.workspace, fabric.lakehouse, name, json.dumps(activity, sort_keys=True))
    with _shared_lock:
        if key not in _shared:
            _shared[key] = PipelineRuns(fabric, name, activity)
        return _shared[key]


# Fabric's connection type: the Copy's source type, its query setting and the dataset type.
_SOURCES = {
    "SQL": ("SqlServerSource", "sqlReaderQuery", "SqlServerTable"),
    "AzureSqlMI": ("SqlMISource", "sqlReaderQuery", "AzureSqlMITable"),
    "AmazonRdsForSqlServer": ("AmazonRdsForSqlServerSource", "sqlReaderQuery", "AmazonRdsForSqlServerTable"),
    "MySql": ("MySqlSource", "query", "MySqlTable"),
    "AzureDatabaseForMySQL": ("AzureMySqlSource", "query", "AzureMySqlTable"),
    "MariaDBForPipeline": ("MariaDBSource", "query", "MariaDBTable"),
    "PostgreSQL": ("PostgreSqlV2Source", "query", "PostgreSqlV2Table"),
    "AzurePostgreSQL": ("AzurePostgreSqlSource", "query", "AzurePostgreSqlTable"),
    "Oracle": ("OracleSource", "oracleReaderQuery", "OracleTable"),
    "Snowflake": ("SnowflakeV2Source", "query", "SnowflakeV2Table"),
    "AmazonRedshift": ("AmazonRedshiftSource", "query", "AmazonRedshiftTable"),
    "GoogleBigQuery": ("GoogleBigQueryV2Source", "query", "GoogleBigQueryV2Object"),
    "Db2": ("Db2Source", "query", "Db2Table"),
    "Teradata": ("TeradataSource", "query", "TeradataTable"),
    "SapHana": ("SapHanaSource", "query", "SapHanaTable"),
    # None of the following has been run against its database.
    "AmazonRdsForOracle": ("AmazonRdsForOracleSource", "oracleReaderQuery", "AmazonRdsForOracleTable"),
    "GreenplumForPipeline": ("GreenplumSource", "query", "GreenplumTable"),
    "Vertica": ("VerticaSource", "query", "VerticaTable"),
    "InformixForPipeline": ("InformixSource", "query", "InformixTable"),
    "Presto": ("PrestoSource", "query", "PrestoObject"),
    "MicrosoftAccess": ("MicrosoftAccessSource", "query", "MicrosoftAccessTable"),
    "Cassandra": ("CassandraSource", "query", "CassandraTable"),
    "AzureDataExplorer": ("AzureDataExplorerSource", "query", "AzureDataExplorerTable"),
    "Kusto": ("AzureDataExplorerSource", "query", "AzureDataExplorerTable"),
    "CosmosDB": ("CosmosDbSqlApiSource", "query", "CosmosDbSqlApiCollection"),
    "Salesforce": ("SalesforceV2Source", "query", "SalesforceV2Object"),
    "SalesforceServiceCloud": ("SalesforceServiceCloudV2Source", "query", "SalesforceServiceCloudV2Object"),
    "Dynamics365": ("DynamicsSource", "query", "DynamicsEntity"),
    "DynamicsCrm": ("DynamicsSource", "query", "DynamicsEntity"),
}
_AZURE_SQL = ("AzureSqlSource", "sqlReaderQuery", "AzureSqlTable")
_SYNAPSE = ("SqlDWSource", "sqlReaderQuery", "AzureSqlDWTable")


def source_settings(connection: ConnectionSpec) -> dict[str, Any]:
    """The Copy's source for a connection, with the query taken from the item."""
    kind = connection.fabric_type or ""
    if kind not in _SOURCES:
        raise ConfigError(
            f"{connection.name}: dqparity can't read a Fabric connection of the type {kind or 'unknown'} through a "
            f"pipeline. It can read these: {', '.join(_SOURCES)}."
        )
    source, query, dataset = _SOURCES[kind]
    host = connection.server.lower().removeprefix("tcp:").split(",")[0].strip()
    if kind == "SQL" and host.endswith(".database.windows.net"):
        source, query, dataset = _AZURE_SQL
    elif kind == "SQL" and host.endswith(".sql.azuresynapse.net"):
        source, query, dataset = _SYNAPSE
    sql_server = query == "sqlReaderQuery"
    settings: dict[str, Any] = {"type": source, query: _expression("@item().sql"), "queryTimeout": "02:00:00"}
    if sql_server:
        settings["partitionOption"] = "None"
    settings["datasetSettings"] = {
        "annotations": [],
        "type": dataset,
        "schema": [],
        "typeProperties": {"database": connection.database} if sql_server and connection.database else {},
        "externalReferences": {"connection": connection.fabric_connection},
    }
    return settings


def _query_activity(source: Mapping[str, Any]) -> dict[str, Any]:
    """A Copy that writes the answer of the item's query to a JSON file in the item's folder."""
    location = {"type": "LakehouseLocation", "folderPath": _expression("@item().folder"), "fileName": _ANSWER}
    sink = {
        "type": "JsonSink",
        "storeSettings": {"type": "LakehouseWriteSettings"},
        "formatSettings": {"type": "JsonWriteSettings", "filePattern": "setOfObjects"},
        "datasetSettings": {
            "annotations": [],
            "type": "Json",
            "schema": {},
            "typeProperties": {"location": location},
            "linkedService": lakehouse_service("Files"),
        },
    }
    return {
        "name": "Run query",
        "type": "Copy",
        "dependsOn": [],
        "policy": {
            "timeout": "0.02:00:00",
            "retry": 0,
            "retryIntervalInSeconds": 30,
            "secureOutput": False,
            "secureInput": False,
        },
        "typeProperties": {"source": dict(source), "sink": sink, "enableStaging": False},
    }


# What the pipeline itself can run into, ahead of what each database is known for.
_PIPELINE_FAILURES = (
    Failure(
        r"DMTS_EntityNotFoundOrUnauthorized|Failed to resolve connection",
        "The pipeline couldn't use the Fabric connection. Check that it still exists, and ask its owner to share it "
        "with you.",
    ),
    Failure(
        r"Login failed|password authentication failed|using password: |ORA-01017|UserErrorInvalidCredential",
        "The database refused the sign-in that the Fabric connection holds. Correct its user or password under "
        "Manage connections and gateways.",
        LoginFailed,
    ),
    Failure(
        r"key 'password' is not found",
        "The Fabric connection holds no password. Fabric can't read a database with a user that has none.",
        LoginFailed,
    ),
)


def _answer(data: bytes) -> list[tuple[Any, ...]]:
    """The rows of an answer file: one JSON object on each line, its values in the order of the query's columns."""
    rows = []
    # Only "\n" ends a line: text can hold U+2028 and other separators as they are.
    for line in data.decode("utf-8-sig").split("\n"):
        if line and line != "\r":
            pairs = json.loads(line, parse_float=Decimal, object_pairs_hook=list)
            rows.append(tuple(value for _, value in pairs))
    return rows


class PipelineClient:
    """Queries through a pipeline, for connections that the notebook can't use itself."""

    def __init__(self, spec: ConnectionSpec, known: Sequence[Failure]) -> None:
        self._name = spec.name
        self._known = known
        source = source_settings(spec)
        properties = source["datasetSettings"]["typeProperties"]
        # The database goes with each item: two settings entries can name one connection with different databases.
        self._database: str | None = properties.get("database")
        if self._database:
            properties["database"] = _expression("@item().database")
        pipeline = f"dqparity_query_{str(spec.fabric_connection)[:8]}"
        self._runs = shared_runs(pipeline, _query_activity(source))

    def rows(self, sql: str) -> list[tuple[Any, ...]]:
        mark = uuid.uuid4().hex
        folder = f"dqparity/{mark}"
        item = {"sql": sql, "folder": folder}
        if self._database:
            item["database"] = self._database
        fabric = self._runs.fabric
        try:
            self._runs.run(item, mark)
            return _answer(fabric.read_file(f"{folder}/{_ANSWER}"))
        except PipelineError as error:
            said = Exception(pipeline_message(str(error)))
            raise failure(self._name, said, (*_PIPELINE_FAILURES, *self._known)) from None
        finally:
            try:
                fabric.delete(folder)
            except Exception as error:
                warnings.warn(f"Couldn't delete Files/{folder}, which holds a query's answer: {error}", stacklevel=2)

    def describe_query(self, sql: str) -> list[Described]:
        raise ConfigError(
            f"{self._name}: the columns of a query can't be read through a pipeline. "
            "Create a view for the query and check the view, or use table and filter."
        )

    def close(self) -> None:
        """Nothing is held open."""
