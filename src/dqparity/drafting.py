"""Writes first check files: for every table of a schema, or for what a load pipeline really did."""

from __future__ import annotations

import itertools
import json
import logging
import re
from collections.abc import Mapping, Sequence
from contextlib import closing
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from fnmatch import fnmatchcase
from html import escape
from pathlib import Path
from typing import Any

import yaml

from . import config, platforms
from .connections import open_client, side_class, sign_in, spark_tables
from .connections.fabric import Fabric, FabricConnection
from .errors import ConfigError, DQParityError, describe
from .model import Column, ConnectionSpec, Family, Settings

_log = logging.getLogger("dqparity")

_SETTINGS_FILE = "dqparity.yml"
# Compared without case, spaces or underscores, best first.
_CUTOFF_NAMES = (
    "updatedat",
    "modifiedat",
    "lastmodified",
    "lastmodifiedat",
    "modifieddate",
    "lastmodifieddate",
    "updateddate",
    "lastupdated",
    "lastupdatedat",
    "updatedon",
    "modifiedon",
)
_PLAIN_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
_GUID = re.compile(r"[0-9a-fA-F]{8}-(?:[0-9a-fA-F]{4}-){3}[0-9a-fA-F]{12}")
_QUOTES = {"postgres": ('"', '"'), "mysql": ("`", "`")}
# Fabric's connection types whose database is fixed by the connection, when a pipeline or a copy reads them.
_POSTGRES_TYPES = ("PostgreSQL", "AzurePostgreSQL")
_MYSQL_TYPES = ("MySql", "AzureDatabaseForMySQL", "MariaDBForPipeline")

# The Copy sources that read a database with SQL.
_DATABASE_SOURCES = frozenset(
    f"{name}Source"
    for name in (  # noqa: SIM905
        "AzureSql SqlServer SqlMI AmazonRdsForSqlServer SqlDW DataWarehouse SqlDatabase FabricSqlDatabase Sql "
        "Oracle AmazonRdsForOracle MySql AzureMySql MariaDB PostgreSql PostgreSqlV2 AzurePostgreSql "
        "Snowflake SnowflakeV2 AmazonRedshift GoogleBigQuery GoogleBigQueryV2 Db2 Teradata SapHana"
    ).split()
)
_FILE_SOURCES = frozenset(
    f"{name}Source" for name in ("Binary", "DelimitedText", "Json", "Parquet", "Excel", "Xml", "Avro", "Orc")
)
_PARTITION_CONDITION = re.compile(r"\?(?:Adf|Df)(?:Dynamic)?RangePartitionCondition")
_CLOCK = (
    r"\b(?:(?:getdate|getutcdate|sysdatetime|sysutcdatetime|sysdatetimeoffset|now|curdate|utc_timestamp)\s*\(\s*\)"
    r"|current_timestamp\b|current_date\b|sysdate\b|systimestamp\b)"
)
_NAME = r"(?:\[(?:[^\]]|\]\])*\]|`[^`]*`|\"[^\"]*\"|[^\s.,;()\[\]`\"']+)"
# One table, read with or without a condition.
_ONE_TABLE = re.compile(
    rf"\s*select\s+(?P<columns>.+?)\s+from\s+(?P<table>{_NAME}(?:\s*\.\s*{_NAME}){{0,2}})"
    rf"(?:\s+with\s*\([^)]*\))?(?:\s+(?:as\s+)?(?P<alias>(?!where\b|with\b){_NAME}))?(?:\s+with\s*\([^)]*\))?"
    r"(?:\s+where\b(?P<condition>.*))?",
    re.IGNORECASE | re.DOTALL,
)


@dataclass
class DraftReport:
    """What `draft` or `draft_from_pipeline` did."""

    written: list[Path] = field(default_factory=list)
    kept: list[Path] = field(default_factory=list)
    without_target: list[str] = field(default_factory=list)
    without_key: list[str] = field(default_factory=list)
    skipped: list[str] = field(default_factory=list)  # "what: why it has no check file"
    fewer_rows: list[str] = field(default_factory=list)  # Copies that wrote fewer rows than they read
    notes: list[str] = field(default_factory=list)
    settings_file: Path | None = None  # written because there was none
    settings_lines: str = ""  # to add under connections: in the existing settings
    # Checks that weren't written because their load adds rows; `map_tables` offers them as suggestions.
    appending: list[dict[str, Any]] = field(default_factory=list)

    def __str__(self) -> str:
        lines = [_counted(self.written, "check file", "written")]
        if self.kept:
            lines.append(_counted(self.kept, "existing file", "left alone"))
        if self.without_target:
            lines.append(_counted(self.without_target, "source table", "without a target"))
        if self.without_key:
            lines.append(
                f"Without a key, so a changed row shows as one missing and one extra: {', '.join(self.without_key)}"
            )
        for title, items in (
            ("No check file for:", self.skipped),
            ("Copies that wrote fewer rows than they read:", self.fewer_rows),
            ("Please note:", list(dict.fromkeys(self.notes))),
        ):
            if items:
                lines += [title, *(f"  {item}" for item in items)]
        if self.settings_file:
            lines.append(f"Wrote {self.settings_file.name} with the connections that were used.")
        if self.settings_lines:
            lines += ["Add these lines under connections: in the settings file:", self.settings_lines]
        return "\n".join(lines)

    def _repr_html_(self) -> str:
        return f"<pre style='background:transparent;color:currentColor'>{escape(str(self))}</pre>"


def _counted(items: Sequence[str | Path], what: str, done: str) -> str:
    names = ", ".join(item.name if isinstance(item, Path) else item for item in items)
    listed = f": {names}" if names else ""
    return f"{len(items)} {what}{'' if len(items) == 1 else 's'} {done}{listed}"


def draft(
    connection: str,
    source_schema: str,
    target_schema: str,
    folder: str | Path,
    settings: str | Path | Mapping[str, Any] | Settings | None = None,
    *,
    include: str | Sequence[str] = "*",
    exclude: str | Sequence[str] = (),
    target_name: str = "{table}",
    overwrite: bool = False,
    variables: Mapping[str, str] | None = None,
    spark: Any = None,
) -> DraftReport:
    """Write one check file for each source table that has a target table. Existing files stay unless `overwrite`."""
    folder = platforms.local_path(folder)
    if not isinstance(settings, Settings):
        settings = config.load_settings(settings or config.find_settings(folder), variables)
    spec = _connection(settings, connection)
    spark = platforms.get_spark(spark)
    if spark is None:
        raise DQParityError("draft lists the target tables with Spark. Run it in a notebook or pass spark=.")

    source_parts, target_parts = config.split_name(source_schema), config.split_name(target_schema)
    targets = {name.casefold(): name for name in spark_tables(spark, target_schema)}
    spec = sign_in(spec, spark)
    if spec.driver == "copy":
        raise ConfigError(
            f"{connection}: dqparity can't list the tables of this source, because it can only copy it. "
            "Use draft_from_pipeline, or write the check files by hand."
        )
    side = side_class(spec)
    # One connection and two queries for the whole draft: a schema can hold hundreds of tables.
    with closing(open_client(spec, spark)) as client:
        tables, keys = side.tables(client, source_schema), side.primary_keys(client, source_schema)

    report = DraftReport()
    taken = {Path(_SETTINGS_FILE).stem}
    folder.mkdir(parents=True, exist_ok=True)
    for table in sorted(tables, key=str.casefold):
        if not _matches(table, include) or _matches(table, exclude):
            continue
        wanted = target_name.format(schema=source_parts[-1], table=table)
        target = targets.get(wanted.casefold())
        if target is None:
            report.without_target.append(table)
            continue
        key = keys.get(table, [])
        if not key:
            report.without_key.append(table)
        stem = _file_name(table, taken)
        path = folder / f"{stem}.yml"
        if path.exists() and not overwrite:
            report.kept.append(path)
            continue
        source = {
            "connection": connection,
            "table": _qualified((*source_parts, table), *_QUOTES.get(spec.type or "", ("[", "]"))),
        }
        text = _check_file(
            _check_name(table, stem, taken),
            source,
            _qualified((*target_parts, target), "`", "`"),
            key,
            _cutoff_column(tables[table]),
        )
        _write(path, text)
        report.written.append(path)
    return report


def _connection(settings: Settings, name: str) -> ConnectionSpec:
    try:
        return settings.connections[name]
    except KeyError:
        known = ", ".join(sorted(settings.connections)) or "none"
        raise ConfigError(
            f"There is no connection called {name}. The settings file defines: {known}. Use one of those."
        ) from None


def _matches(table: str, patterns: str | Sequence[str]) -> bool:
    patterns = [patterns] if isinstance(patterns, str) else patterns
    return any(fnmatchcase(table.casefold(), pattern.casefold()) for pattern in patterns)


def _file_name(table: str, taken: set[str]) -> str:
    """A file name without its ending that is valid everywhere and not yet used, whatever the case."""
    stem = re.sub(r'[<>:"/\\|?*\x00-\x1f]', "_", table).strip(". ") or "table"
    name, number = stem, 1
    while name.casefold() in taken:
        number += 1
        name = f"{stem}_{number}"
    taken.add(name.casefold())
    return name


def _check_name(name: str, stem: str, taken: set[str]) -> str:
    """The table's name, or its file's name when another check has that name already: names must be unique."""
    folded = name.casefold()
    # The settings file's own name is kept back from files, but it can name a check.
    return stem if stem.casefold() != folded and folded in taken - {Path(_SETTINGS_FILE).stem} else name


def _write(path: Path, text: str) -> None:
    path.write_text(text, encoding="utf-8", newline="\n")


def _cutoff_column(columns: Sequence[Column]) -> str | None:
    """The column that most likely says when a row last changed."""
    dated = {
        re.sub(r"[ _]", "", column.name).casefold(): column.name
        for column in columns
        if column.type.family in (Family.TIMESTAMP, Family.DATE)
    }
    return next((dated[name] for name in _CUTOFF_NAMES if name in dated), None)


def _check_file(
    name: str,
    source: Mapping[str, str],
    target: str,
    keys: Sequence[str],
    cutoff: str | None,
    *,
    rename: Mapping[str, str] | None = None,
    ignore: Sequence[str] = (),
    comments: Sequence[str] = (),
) -> str:
    lines = [f"# {comment}" for comment in comments]
    lines += [f"name: {_yaml(name)}", _section("source", source), _section("target", {"table": target})]
    if keys:
        lines.append(f"keys: {_yaml(list(keys))}")
    columns: dict[str, Any] = {}
    if rename:
        columns["rename"] = dict(rename)
    if ignore:
        columns["ignore"] = list(ignore)
    if columns:
        lines.append(f"columns: {_yaml(columns)}")
    if cutoff is not None:
        lines += [
            "# To leave out rows changed in the last 15 minutes, remove the # from the next three lines.",
            "# cutoff:",
            f"#   column: {_yaml(cutoff)}",
            "#   lag: 15m",
        ]
    return "\n".join(lines) + "\n"


def _qualified(parts: Sequence[str], opening: str, closing: str) -> str:
    """A table name that `config.split_name` reads back into the same parts."""
    return ".".join(
        part if _PLAIN_NAME.fullmatch(part) else f"{opening}{part.replace(closing, closing * 2)}{closing}"
        for part in parts
    )


def _literal(value: Any) -> Any:
    """The value with `${` kept from being read as a variable."""
    if isinstance(value, str):
        return value.replace("${", "$${")
    if isinstance(value, Mapping):
        return {_literal(key): _literal(item) for key, item in value.items()}
    if isinstance(value, list | tuple):
        return [_literal(item) for item in value]
    return value


def _yaml(value: str | list[str] | Mapping[str, Any]) -> str:
    """The value as YAML on one line."""
    text = yaml.safe_dump(
        _literal(value), default_flow_style=True, width=1_000_000, allow_unicode=True, sort_keys=False
    )
    return text.removesuffix("\n").removesuffix("\n...")


class _BlockDumper(yaml.SafeDumper):
    """Writes a text of several lines as a block, which reads like the original."""


def _block_text(dumper: yaml.SafeDumper, value: str) -> yaml.ScalarNode:
    return dumper.represent_scalar("tag:yaml.org,2002:str", value, style="|" if "\n" in value else None)


_BlockDumper.add_representer(str, _block_text)


def _section(key: str, values: Mapping[str, str]) -> str:
    if any("\n" in value for value in values.values()):
        data = {key: _literal(values)}
        text = yaml.dump(data, Dumper=_BlockDumper, width=1_000_000, allow_unicode=True, sort_keys=False)
        # Some rare characters don't survive a block, so what was written is read back.
        if yaml.safe_load(text) == data:
            return text.removesuffix("\n")
    return f"{key}: {_yaml(values)}"


# Drafting from a pipeline.


class _Skip(Exception):
    """Why a Copy gets no check file."""


APPENDS = "this load adds rows: confirm it if every run loads all of them"


@dataclass(frozen=True)
class _Item:
    """A database that is a Fabric item, which a Copy reads without a connection."""

    server: str
    database: str


@dataclass(frozen=True)
class _Query:
    """What a Copy's query does, as far as it matters for checking it."""

    text: str  # without a closing semicolon or a sort order, which a check can't run
    table: tuple[str, ...] | None = None  # the one table it reads
    bare: tuple[bool, ...] = ()  # which parts of the table's name are written without quotes
    table_text: str = ""
    columns: str = ""
    filterable: bool = False  # it is SELECT * FROM table, with or without a condition that can stand alone
    condition: str | None = None
    restricted: bool = False  # reads only some rows
    clock: bool = False  # the condition depends on the current time
    clock_columns: tuple[str, ...] = ()  # columns that hold the current time


@dataclass(frozen=True)
class _Copy:
    """One Copy of a run, from a database into a lakehouse table."""

    when: datetime
    schema: str | None
    table: str
    lakehouse: str  # its ID
    lakehouse_name: str
    replaces: bool  # whether it empties the table first
    upsert_keys: tuple[str, ...]
    source: str | _Item  # a connection's ID, or a Fabric item
    database: str | None
    source_table: tuple[str, ...] | None
    query: str | None
    mysql: bool
    mappings: tuple[tuple[str, str], ...]  # (source column, target column)
    unreadable_mapping: bool
    rows_read: int | None
    rows_copied: int | None
    # For a source that can't be turned into a table or query: what the Copy read, to run it again.
    copied: Mapping[str, Any] | None = None

    @property
    def label(self) -> str:
        return f"{self.schema}.{self.table}" if self.schema else self.table


@dataclass(frozen=True)
class _Plan:
    """The check to write for one target table."""

    copy: _Copy
    table: tuple[str, ...] | None
    bare: tuple[bool, ...]
    query: str | None
    condition: str | None
    ignore: tuple[str, ...]
    comments: tuple[str, ...]


def draft_from_pipeline(
    pipeline: str,
    folder: str | Path,
    settings: str | Path | Mapping[str, Any] | Settings | None = None,
    *,
    workspace: str | None = None,
    run: str | None = None,
    overwrite: bool = False,
    variables: Mapping[str, str] | None = None,
    spark: Any = None,
) -> DraftReport:
    """Write one check file for each lakehouse table that a Fabric pipeline loaded in its latest completed run.

    `pipeline` is a name or ID, `workspace` the ID of its workspace when that isn't the notebook's. The activity runs
    of that run, or of `run`, say what was really copied. Existing files stay unless `overwrite`, and an existing
    settings file is never changed.
    """
    folder = platforms.local_path(folder)
    write_settings = False
    if not isinstance(settings, Settings):
        # A file name in the folder makes this look in the folder itself, even before it exists.
        found = settings if settings is not None else config.find_settings(folder / _SETTINGS_FILE)
        write_settings = found is None
        settings = config.load_settings(found, variables)
    spark = platforms.get_spark(spark)
    fabric = Fabric()
    report = DraftReport()
    plans = _plans(_activities(fabric, pipeline, workspace, run), fabric.lakehouse, report)

    sources = _Sources(fabric, settings, spark, report)
    try:
        _write_checks(plans, sources, folder, overwrite, report)
    finally:
        sources.close()

    lines = sources.new_lines()
    if lines and write_settings and not (folder / _SETTINGS_FILE).exists():
        folder.mkdir(parents=True, exist_ok=True)
        report.settings_file = folder / _SETTINGS_FILE
        _write(
            report.settings_file,
            "# The connections that the pipeline's last run used.\nconnections:\n" + lines + "\n"
            "# To save the results, remove the # from the next two lines.\n# results:\n#   schema: dq\n",
        )
    else:
        report.settings_lines = lines
    return report


def _activities(fabric: Fabric, pipeline: str, workspace: str | None, run: str | None) -> list[dict[str, Any]]:
    """The activity runs of a pipeline's run, and of the pipelines that it called."""
    if workspace is not None and not _GUID.fullmatch(workspace):
        raise ConfigError("Give workspace= the workspace's ID, the long code after /groups/ in its address.")
    found = pipeline if _GUID.fullmatch(pipeline) else fabric.item("DataPipeline", pipeline, workspace)
    if not found:
        raise DQParityError(f"There is no pipeline called {pipeline}. Check its name, and pass workspace=.")
    runs = [item for item in fabric.runs(found, workspace) if item.get("jobType", "Pipeline") == "Pipeline"]
    if run is None:
        chosen = next((item for item in runs if item.get("status") == "Completed"), None)
        if chosen is None:
            raise DQParityError(
                f"The pipeline {pipeline} has no completed run. Run it first. A pipeline that only another one "
                "calls has no runs of its own: name the calling pipeline."
            )
    else:
        chosen = next((item for item in runs if item.get("id") == run), {"id": run})
    started = _time(chosen.get("startTimeUtc"))
    since = (started or datetime.now(UTC) - timedelta(days=90)) - timedelta(days=1)
    ended = _time(chosen.get("endTimeUtc"))
    until = ended + timedelta(days=1) if ended else None

    activities: list[dict[str, Any]] = []
    waiting, seen = [str(chosen["id"])], set()
    while waiting:
        current = waiting.pop(0)
        if current in seen:
            continue
        seen.add(current)
        for activity in fabric.activities(current, since, until, workspace):
            activities.append(activity)
            if activity.get("activityType") in ("ExecutePipeline", "InvokePipeline"):
                child = (activity.get("output") or {}).get("pipelineRunId")
                if child:
                    waiting.append(str(child))
    if not activities:
        raise DQParityError(f"No activities are kept for that run of {pipeline}. Run the pipeline again, then draft.")
    if not any(activity.get("activityType") == "Copy" for activity in activities):
        raise DQParityError(f"There is no Copy activity in that run of {pipeline}, so there is nothing to check.")
    return activities


def _time(text: Any) -> datetime | None:
    try:
        found = datetime.fromisoformat(str(text))
    except ValueError:
        return None
    return found if found.tzinfo else found.replace(tzinfo=UTC)


def _plans(activities: Sequence[Mapping[str, Any]], attached: str | None, report: DraftReport) -> list[_Plan]:
    """Work out which checks the run's Copies ask for."""
    copies: dict[tuple[str, str, str], list[_Copy]] = {}
    failed: list[_Copy] = []
    skipped: list[str] = []
    for activity in activities:
        if activity.get("activityType") != "Copy":
            continue
        name = str(activity.get("activityName"))
        succeeded = activity.get("status") == "Succeeded"
        try:
            copy = _read_copy(activity)
        except _Skip as reason:
            if succeeded:
                skipped.append(f"{reason.args[0] if len(reason.args) > 1 else name}: {reason.args[-1]}")
            continue
        if succeeded:
            key = (copy.lakehouse, (copy.schema or "dbo").casefold(), copy.table.casefold())
            copies.setdefault(key, []).append(copy)
        else:
            failed.append(copy)
    for copy in failed:
        if (copy.lakehouse, (copy.schema or "dbo").casefold(), copy.table.casefold()) not in copies:
            skipped.append(f"{copy.label}: its Copy didn't succeed in that run.")

    lakehouse = _main_lakehouse(copies, attached)
    plans = []
    for (found, _, _), group in sorted(copies.items(), key=lambda item: (item[0][2], item[0][1])):
        group.sort(key=lambda copy: copy.when)
        latest = group[-1]
        if found != lakehouse:
            skipped.append(
                f"{latest.label}: it is in the lakehouse {latest.lakehouse_name}, and check files only name schema "
                "and table. Attach that lakehouse and draft again into another folder."
            )
            continue
        start = max((number for number, copy in enumerate(group) if copy.replaces), default=0)
        try:
            plans.append(_plan(group[start:], report))
        except _Skip as reason:
            skipped.append(f"{latest.label}: {reason}")
        for copy in group[start:]:
            if copy.rows_read is not None and copy.rows_copied is not None and copy.rows_copied < copy.rows_read:
                report.fewer_rows.append(f"{copy.label}: read {copy.rows_read}, wrote {copy.rows_copied}")
    report.skipped += dict.fromkeys(skipped)
    if plans and attached and lakehouse and lakehouse != attached.casefold():
        report.notes.append(
            f"The tables are in the lakehouse {plans[0].copy.lakehouse_name}. Attach it as the notebook's default "
            "lakehouse before you run the checks."
        )
    return plans


def _main_lakehouse(copies: Mapping[tuple[str, str, str], Sequence[_Copy]], attached: str | None) -> str:
    """The lakehouse whose tables get checks: the attached one, else the one with the most tables."""
    found = [lakehouse for lakehouse, _, _ in copies]
    if attached and attached.casefold() in found:
        return attached.casefold()
    return max(sorted(set(found)), key=found.count, default="")


def _read_copy(activity: Mapping[str, Any]) -> _Copy:
    """What one Copy did, from its input, where every expression is filled in."""
    given = activity.get("input") or {}
    if "SecureInput" in given:
        raise _Skip("its input is hidden (secureInput), so what it copied is unknown.")
    sink, source = given.get("sink") or {}, given.get("source") or {}
    sink_data, data = sink.get("datasetSettings") or {}, source.get("datasetSettings") or {}
    written_to = sink_data.get("typeProperties") or {}
    place = _location(sink_data)
    if sink.get("type") != "LakehouseTableSink" and sink_data.get("type") != "LakehouseTable":
        raise _Skip(f"it doesn't write a lakehouse table (its target is {sink.get('type')}).")
    table = _text(written_to.get("table")) or _text(written_to.get("tableName"))
    if not table or (place.get("typeProperties") or {}).get("rootFolder") == "Files":
        raise _Skip("it writes files, not a table.")
    schema = _text(written_to.get("schema"))
    label = f"{schema}.{table}" if schema else table

    kind = str(source.get("type"))
    read_from = data.get("typeProperties") or {}
    item = _location(data)
    if kind == "LakehouseTableSource":
        raise _Skip(label, "its source is a lakehouse table. Write this check by hand, without a connection.")
    if kind not in _DATABASE_SOURCES or kind in _FILE_SOURCES or "location" in read_from:
        return _loaded(activity, label, _copied(label, given))
    if source.get("sqlReaderStoredProcedureName"):
        raise _Skip(label, "it reads a stored procedure.")
    connection = _text((data.get("externalReferences") or {}).get("connection"))
    found: str | _Item
    database = _text(read_from.get("database"))
    if connection:
        found = connection
    else:
        server = _text((item.get("typeProperties") or {}).get("endpoint"))
        database = database or _text(item.get("name"))
        if not server or not database:
            raise _Skip(
                label,
                "its source is a Fabric item, not a connection. Add a connection with that item's SQL server and "
                "database to dqparity.yml, and write this check by hand.",
            )
        found = _Item(server, database)

    query = next(
        (text for name in ("sqlReaderQuery", "query", "oracleReaderQuery") if (text := _text(source.get(name)))),
        None,
    )
    name = _text(read_from.get("table"))
    source_table: tuple[str, ...] | None = None
    if name:
        parent = _text(read_from.get("schema"))
        source_table = (parent, name) if parent else (name,)
    elif name := _text(read_from.get("tableName")):
        try:
            source_table = config.split_name(name)
        except ConfigError:
            source_table = (name,)
    if query is None and source_table is None:
        raise _Skip(label, "the run doesn't say which table or query it read.")

    mappings, unreadable = _mappings(given.get("translator"))
    return replace(
        _loaded(activity, label, None),
        source=found,
        database=database,
        source_table=source_table,
        query=query,
        mysql="MySql" in kind or "MariaDB" in kind,
        mappings=mappings,
        unreadable_mapping=unreadable,
    )


def _copied(label: str, given: Mapping[str, Any]) -> dict[str, Any]:
    """What it takes to run a Copy's source again, when it holds nothing that must not be written down."""
    source = dict(given["source"])
    if isinstance(dataset := source.get("datasetSettings"), Mapping):
        source["datasetSettings"] = {key: value for key, value in dataset.items() if key != "annotations"}
    kept: dict[str, Any] = {"source": source}
    translator = given.get("translator")
    if isinstance(translator, str):
        try:
            translator = json.loads(translator)
        except ValueError:
            raise _Skip(label, "its column mapping can't be read.") from None
    if translator:
        kept["translator"] = translator
    if given.get("enableStaging") in (True, "true", "True"):
        kept["enableStaging"] = True
    if problem := config.copy_problem(kept):
        raise _Skip(label, f"its source {problem}")
    return kept


def _loaded(activity: Mapping[str, Any], label: str, copied: Mapping[str, Any] | None) -> _Copy:
    """What one Copy wrote; the source's table or query is added by the caller."""
    given = activity.get("input") or {}
    sink = given.get("sink") or {}
    sink_data = sink.get("datasetSettings") or {}
    written_to = sink_data.get("typeProperties") or {}
    place = _location(sink_data)
    table = _text(written_to.get("table")) or _text(written_to.get("tableName"))
    upsert = sink.get("upsertSettings") or {}
    mode = str(sink.get("tableActionOption") or sink.get("writeMethod") or sink.get("writeBehavior") or "Append")
    mode = mode.casefold()
    empties = str(sink.get("preCopyScript") or "").lstrip().casefold().startswith("truncate ")
    output = activity.get("output") or {}
    assert table is not None  # the caller has checked it
    return _Copy(
        when=_time(activity.get("activityRunEnd")) or datetime.min.replace(tzinfo=UTC),
        schema=_text(written_to.get("schema")),
        table=table,
        lakehouse=str((place.get("typeProperties") or {}).get("artifactId") or "").casefold(),
        lakehouse_name=str(place.get("name") or "that the Copy writes to"),
        replaces=empties or ("overwrite" in mode and "upsert" not in mode),
        upsert_keys=tuple(key for key in map(_text, upsert.get("keys") or ()) if key),
        source="",
        database=None,
        source_table=None,
        query=None,
        mysql=False,
        mappings=(),
        unreadable_mapping=False,
        rows_read=output.get("rowsRead"),
        rows_copied=output.get("rowsCopied"),
        copied=copied,
    )


def _location(dataset: Mapping[str, Any]) -> Mapping[str, Any]:
    """Which Fabric item a dataset is in, as a name and properties; empty without one."""
    place = dataset.get("connectionSettings") or dataset.get("linkedService") or {}
    return {"name": place.get("name"), **(place.get("properties") or {})}


def _text(value: Any) -> str | None:
    """A filled-in setting, also when it is still wrapped as an expression."""
    if isinstance(value, Mapping):
        value = value.get("value")
    return value if isinstance(value, str) and value.strip() and not value.startswith("@") else None


def _mappings(translator: Any) -> tuple[tuple[tuple[str, str], ...], bool]:
    """The Copy's column mapping by name, and whether parts of it couldn't be read."""
    if isinstance(translator, str):
        try:
            translator = json.loads(translator)
        except ValueError:
            return (), True
    if not isinstance(translator, Mapping):
        return (), False
    found: list[tuple[str | None, str | None]] = []
    for mapping in translator.get("mappings") or ():
        found.append((_mapped_name(mapping.get("source")), _mapped_name(mapping.get("sink"))))
    older = translator.get("columnMappings")
    if isinstance(older, str):
        older = dict(part.split(":", 1) for part in older.split(",") if ":" in part)
    if isinstance(older, Mapping):
        found += [(str(source).strip(), str(sink).strip()) for source, sink in older.items()]
    readable = tuple((source, sink) for source, sink in found if source and sink)
    return readable, len(readable) < len(found)


def _mapped_name(column: Any) -> str | None:
    """A column's name in a mapping, given as a name or as a simple path such as $['a'] or $.a."""
    if not isinstance(column, Mapping):
        return None
    if column.get("name"):
        return str(column["name"])
    path = str(column.get("path") or "")
    match = re.fullmatch(r"(?:\$)?\['([^']+)'\]|(?:\$\.)?([^.\[\]$']+)", path)
    return (match[1] or match[2]) if match else None


def _masked(query: str, mysql: bool) -> str:
    """The query with the same length, without comments and with the inside of quotes blanked out."""
    string = r"'(?:\\.|''|[^'\\])*'" if mysql else r"'(?:''|[^'])*'"
    comment = r"--[^\n]*|/\*.*?\*/" + (r"|#[^\n]*" if mysql else "")

    def blank(match: re.Match[str]) -> str:
        found = match[0]
        if match["comment"] is not None:
            return " " * len(found)
        return found[0] + "_" * (len(found) - 2) + found[-1]

    pattern = rf"(?P<comment>{comment})|{string}|\"[^\"]*\"|`[^`]*`|\[(?:[^\]]|\]\])*\]"
    return re.sub(pattern, blank, query, flags=re.DOTALL)


def _outer(masked: str) -> str:
    """The masked query with everything in brackets blanked out too."""
    depth, result = 0, []
    for character in masked:
        depth -= character == ")"
        result.append("_" if depth > 0 else character)
        depth += character == "("
    return "".join(result)


def _clock_columns(query: str, masked: str, outer: str) -> tuple[str, ...]:
    """The names of the selected columns that hold the current time."""
    select = re.match(r"\s*select\b", masked, re.IGNORECASE)
    assert select is not None  # only a SELECT gets this far
    listed = re.search(r"\bfrom\b", outer, re.IGNORECASE)
    end = listed.start() if listed else len(outer)
    edges = [select.end(), *(comma.start() for comma in re.finditer(",", outer[:end])), end]
    names = []
    for start, stop in itertools.pairwise(edges):
        item = masked[start:stop].lstrip(",")
        offset = stop - len(item)
        if not re.search(_CLOCK, item, re.IGNORECASE):
            continue
        # "expression AS name", "expression name" or T-SQL's "name = expression".
        named = re.search(rf"(?:\bas\s+|\)\s*|\s)({_NAME})\s*$", item, re.IGNORECASE) or re.match(
            rf"\s*({_NAME})\s*=", item
        )
        if named:
            names.append(query[offset + named.start(1) : offset + named.end(1)].strip("[]`\"'"))
    return tuple(names)


def _read_query(query: str, mysql: bool) -> _Query:
    query = _PARTITION_CONDITION.sub("1=1", query)
    if re.search(r"\?(?:Adf|Df)\w+", query):
        raise _Skip("its query has partition placeholders that only the Copy can fill in.")
    # A block in the check file needs plain line ends. Inside a text they are left as they are.
    if not any("\n" in quoted[0] for quoted in re.finditer(r"'[^']*'", query)):
        query = "\n".join(line.rstrip() for line in query.replace("\r\n", "\n").split("\n"))
    masked = _masked(query, mysql)
    end = len(masked.rstrip().rstrip(";").rstrip())
    start = len(query) - len(query.lstrip())
    query, masked = query[start:end], masked[start:end]
    if ";" in masked:
        raise _Skip("its query holds more than one statement.")
    first = re.match(r"\s*(\w+)", masked)
    if not first or first[1].casefold() != "select":
        word = first[1].upper() if first else "something else"
        raise _Skip(f"its query starts with {word}, and only a SELECT can be checked. Make it a view.")

    outer = _outer(masked)
    limited = re.search(r"\b(?:top|limit|offset|fetch|tablesample)\b", masked, re.IGNORECASE) is not None
    order = re.search(r"\border\s+by\b", outer, re.IGNORECASE)
    if order and not limited:
        end = len(masked[: order.start()].rstrip())
        query, masked, outer = query[:end], masked[:end], outer[:end]
    restricted = limited or re.search(r"\b(?:where|having|qualify)\b", masked, re.IGNORECASE) is not None

    where = re.search(r"\bwhere\b", outer, re.IGNORECASE)
    clock = where is not None and re.search(_CLOCK, masked[where.start() :], re.IGNORECASE) is not None
    found = _Query(text=query, restricted=restricted, clock=clock, clock_columns=_clock_columns(query, masked, outer))

    one = _ONE_TABLE.fullmatch(masked)
    if not one or re.search(r"\b(?:union|intersect|except|group\s+by|having|join)\b", outer, re.IGNORECASE):
        return found
    columns = query[one.start("columns") : one.end("columns")]
    listed = masked[one.start("columns") : one.end("columns")]
    if re.match(r"(?:distinct|top)\b", listed, re.IGNORECASE) or re.search(
        r"\b(?:count|sum|min|max|avg)\s*\(", listed, re.IGNORECASE
    ):
        return found
    table_text = query[one.start("table") : one.end("table")]
    try:
        table = config.split_name(table_text)
    except ConfigError:
        return found
    bare = tuple(part[0] not in '["`' for part in re.findall(_NAME, table_text))
    condition = None if one["condition"] is None else query[one.start("condition") :].strip()
    # A sort order or a row limit after the condition belongs to the query, not to the condition.
    after = outer[one.start("condition") :] if condition else ""
    filterable = (
        columns.strip() == "*"
        and one["alias"] is None
        and not re.search(r"\b(?:order\s+by|limit|offset|fetch)\b", after, re.IGNORECASE)
    )
    return replace(
        found,
        table=table,
        bare=bare,
        table_text=table_text,
        columns=columns,
        filterable=filterable,
        condition=condition,
    )


def _plan(copies: Sequence[_Copy], report: DraftReport) -> _Plan:
    """The check for a table that these Copies filled, the first of them replacing what was there."""
    latest = copies[-1]
    if any(copy.copied is not None for copy in copies):
        if any(copy.copied != latest.copied for copy in copies):
            raise _Skip("several Copies put different sources into it, so no single source matches it.")
        return _Plan(latest, None, (), None, None, (), ())
    queries = [None if copy.query is None else _read_query(copy.query, copy.mysql) for copy in copies]
    query = queries[-1]
    sources = set()
    for copy, read in zip(copies, queries, strict=True):
        table = copy.source_table if read is None else read.table
        what = tuple(part.casefold() for part in table) if table else (read.text if read else "",)
        # A schema left out and the default schema are the same table.
        sources.add((copy.source, (copy.database or "").casefold(), what[-1], what[-2:-1] or ("dbo",)))
    if len(sources) > 1:
        raise _Skip("several Copies put different sources into it, so no single source matches it.")

    # Appending rows that a condition picked: the query holds only the last part of the table.
    incremental = any(
        read is not None and read.restricted and not copy.replaces for copy, read in zip(copies, queries, strict=True)
    ) or (len(copies) > 1 and any(read is not None and read.restricted for read in queries))
    comments: list[str] = []
    ignore: list[str] = []
    if query is None:
        plan = _Plan(latest, latest.source_table, (), None, None, (), ())
    elif incremental:
        if query.table is None:
            raise _Skip(
                "it is loaded in parts by a query that doesn't read one table, so the query only holds the last "
                "part. Write this check by hand."
            )
        comments.append(
            "The pipeline adds to this table with a condition, so the whole source table is compared, without it."
        )
        report.notes.append(f"{latest.label} is loaded in parts, so its check compares the whole source table.")
        if re.fullmatch(r"(?:.*\.)?\*", query.columns.strip()):
            plan = _Plan(latest, query.table, query.bare, None, None, (), ())
        else:
            text = f"SELECT {query.columns} FROM {query.table_text}"
            plan = _Plan(latest, None, (), text, None, (), ())
    else:
        if query.clock:
            raise _Skip("its condition uses the current time, so it now picks other rows than during the load.")
        if query.clock_columns:
            comments.append("The query writes the current time into the ignored columns.")
            ignore += query.clock_columns
        if query.filterable and (query.condition is not None or not query.restricted):
            plan = _Plan(latest, query.table, query.bare, None, query.condition, (), ())
        else:
            plan = _Plan(latest, None, (), query.text, None, (), ())
    if latest.unreadable_mapping:
        report.notes.append(f"{latest.label}: parts of its column mapping couldn't be read. Check columns: rename.")
    return replace(plan, ignore=tuple(ignore), comments=tuple(comments))


@dataclass
class _Source:
    """One entry of the settings' connections, and what has been read from its database."""

    name: str
    spec: ConnectionSpec
    new_lines: str = ""  # empty when the settings have the entry already
    signed_in: ConnectionSpec | None = None
    client: Any = None
    failed: bool = False
    schemas: dict[str, tuple[dict[str, list[Column]], dict[str, list[str]]]] = field(default_factory=dict)


class _Sources:
    """Finds the settings entry of each source, and reads keys and columns where the database can be asked."""

    def __init__(self, fabric: Fabric, settings: Settings, spark: Any, report: DraftReport) -> None:
        self._fabric = fabric
        self._settings = settings
        self._spark = spark
        self._report = report
        self._found: dict[tuple[Any, ...], _Source] = {}
        self._connections: dict[str, FabricConnection | None] = {}

    def of(self, copy: _Copy) -> tuple[_Source, str]:
        """The Copy's settings entry, and the database that its table's name has to start with, if any."""
        database, prefix = copy.database, ""
        if isinstance(copy.source, str):
            found = self._looked_up(copy.source)
            own = found.path.partition(";")[2].strip() if found else ""
            # A Copy that names no database reads the connection's own.
            database = database or own or None
            if found and database and own and database.casefold() != own.casefold():
                if found.type in _MYSQL_TYPES:
                    database, prefix = own, database
                elif found.type in _POSTGRES_TYPES:
                    # Kept, so that a table of the same name in the connection's own database isn't read instead.
                    self._report.notes.append(
                        f"{copy.label} was copied from the database {database}, but the Fabric connection names {own}. "
                        f"Only a direct connection can read {database} then. If the run says that a pipeline can't, "
                        f"use a Fabric connection to {database}."
                    )
        key = (copy.source, (database or "").casefold())
        if key not in self._found:
            source = copy.source
            self._found[key] = self._item(source) if isinstance(source, _Item) else self._connected(source, database)
        return self._found[key], prefix

    def _item(self, item: _Item) -> _Source:
        for name, spec in self._settings.connections.items():
            if (
                spec.server.casefold() == item.server.casefold()
                and spec.database.casefold() == item.database.casefold()
            ):
                return _Source(name, spec)
        name = self._unused(item.database)
        self._report.notes.append(
            f"{item.database} is a Fabric item, read through the connection {name} by its SQL server. "
            "If signing in fails, check the database name there."
        )
        lines = f"  {_yaml(name)}:  # a Fabric item\n    server: {_yaml(item.server)}\n"
        lines += f"    database: {_yaml(item.database)}\n"
        return _Source(name, ConnectionSpec(name, server=item.server, database=item.database), lines)

    def _connected(self, identifier: str, database: str | None) -> _Source:
        found = self._looked_up(identifier)
        path = found.path.partition(";")[2].strip() if found else ""
        wanted = {identifier.casefold(), *([found.name.casefold()] if found else [])}
        for name, spec in self._settings.connections.items():
            written = spec.fabric_connection
            if written is None and isinstance(spec.auth, Mapping):
                written = spec.auth.get("fabric_connection")
            if written is None or written.casefold() not in wanted:
                continue
            used = spec.database or path
            if not database or not used or used.casefold() == database.casefold():
                return _Source(name, spec)
        title = found.name if found else f"source_{identifier[:8]}"
        name = self._unused(title)
        comment = " ".join(title.split())
        lines = (
            f'  {_yaml(name)}:  # the Fabric connection "{comment}"\n    fabric_connection: {json.dumps(identifier)}\n'
        )
        own = database if database and database.casefold() != path.casefold() else ""
        if own:
            lines += f"    database: {_yaml(own)}\n"
        spec = ConnectionSpec(name, database=own, type=None, fabric_connection=identifier)
        return _Source(name, spec, lines)

    def _looked_up(self, identifier: str) -> FabricConnection | None:
        if identifier not in self._connections:
            try:
                self._connections[identifier] = self._fabric.connection(identifier)
            except DQParityError as error:
                self._connections[identifier] = None
                self._report.notes.append(str(error))
        return self._connections[identifier]

    def _unused(self, title: str) -> str:
        stem = re.sub(r"[^\w-]+", "_", title).strip("_") or "source"
        taken = {name.casefold() for name in self._settings.connections}
        taken |= {source.name.casefold() for source in self._found.values()}
        name, number = stem, 1
        while name.casefold() in taken:
            number += 1
            name = f"{stem}_{number}"
        return name

    def read(
        self, source: _Source, table: tuple[str, ...], bare: tuple[bool, ...]
    ) -> tuple[tuple[str, ...], list[Column], list[str]]:
        """The table's name as the database has it, its columns and its primary key, as far as they can be read."""
        spec = self._sign_in(source)
        if spec is None:
            # PostgreSQL reads a name without quotes in lower case.
            if source.spec.type == "postgres" and bare:
                table = tuple(part.lower() if plain else part for part, plain in zip(table, bare, strict=True))
            return table, [], []
        default = {"sqlserver": "dbo", "postgres": "public"}.get(spec.type or "", spec.database)
        parts = table if len(table) > 1 else (default, *table)
        schema = _qualified(parts[:-1], "[", "]")
        if schema not in source.schemas:
            try:
                side = side_class(spec)
                if source.client is None:
                    source.client = open_client(spec, self._spark)
                source.schemas[schema] = (
                    side.tables(source.client, schema),
                    side.primary_keys(source.client, schema),
                )
            except Exception as error:
                self._report.notes.append(f"Keys weren't read from {source.name}: {_reason(error)}")
                source.schemas[schema] = ({}, {})
        tables, keys = source.schemas[schema]
        names = [name for name in tables if name.casefold() == table[-1].casefold()]
        name = table[-1] if table[-1] in names else names[0] if len(names) == 1 else None
        if name is None:
            return table, [], []
        return (*table[:-1], name), tables[name], keys.get(name, [])

    def _sign_in(self, source: _Source) -> ConnectionSpec | None:
        if source.signed_in is None and not source.failed:
            try:
                spec = sign_in(source.spec, self._spark)
                if spec.driver == "copy":
                    source.failed = True
                    self._report.notes.append(
                        f"Keys weren't read from {source.name}: dqparity can only copy this kind of database."
                    )
                else:
                    source.signed_in = spec
            except Exception as error:
                source.failed = True
                self._report.notes.append(f"Keys weren't read from {source.name}: {_reason(error)}")
        return source.signed_in

    def note(self, text: str) -> None:
        self._report.notes.append(text)

    def new_lines(self) -> str:
        return "".join(source.new_lines for source in self._found.values()).rstrip("\n")

    def close(self) -> None:
        for source in self._found.values():
            if source.client is not None:
                source.client.close()


def _reason(error: Exception) -> str:
    return str(error) if isinstance(error, DQParityError) else describe(error)


def _write_checks(
    plans: Sequence[_Plan], sources: _Sources, folder: Path, overwrite: bool, report: DraftReport
) -> None:
    tables = [plan.copy.table.casefold() for plan in plans]
    taken = {Path(_SETTINGS_FILE).stem}
    for plan in plans:
        copy = plan.copy
        name = copy.label if tables.count(copy.table.casefold()) > 1 else copy.table
        stem = _file_name(name, taken)
        path = folder / f"{stem}.yml"
        if copy.copied is not None:
            _write_copied(copy, name, path, overwrite, report)
            continue
        try:
            source, database = sources.of(copy)
            if path.exists() and not overwrite:
                report.kept.append(path)
                continue
            text, has_keys = _pipeline_check(plan, _check_name(name, stem, taken), source, sources, database)
            # One file that can't be read back would stop the whole run.
            settings = Settings(connections={source.name: source.spec})
            config.load_checks(yaml.safe_load(text), settings)
        except Exception as error:
            _log.debug("No check file for %s", copy.label, exc_info=True)
            report.skipped.append(f"{copy.label}: its check file couldn't be written: {_reason(error)}")
            continue
        folder.mkdir(parents=True, exist_ok=True)
        _write(path, text)
        report.written.append(path)
        if not has_keys:
            report.without_key.append(copy.label)


def _write_copied(copy: _Copy, name: str, path: Path, overwrite: bool, report: DraftReport) -> None:
    """The check of a source that is copied again as it was loaded."""
    assert copy.copied is not None
    target = _qualified([part for part in (copy.schema, copy.table) if part], "`", "`")
    document: dict[str, Any] = {"name": name, "source": {"copy": _literal(copy.copied)}, "target": {"table": target}}
    if copy.upsert_keys:  # the copy has the target's column names
        document["keys"] = list(copy.upsert_keys)
    if not copy.replaces:
        report.appending.append(document)
        report.skipped.append(f"{copy.label}: {APPENDS}.")
        return
    if path.exists() and not overwrite:
        report.kept.append(path)
        return
    text = "\n".join(f"{key}: {_yaml(value) if key != 'source' else _flow(value)}" for key, value in document.items())
    path.parent.mkdir(parents=True, exist_ok=True)
    _write(path, f"# The source is copied again as the pipeline loaded it.\n{text}\n")
    report.written.append(path)
    if not copy.upsert_keys:
        report.without_key.append(copy.label)


class _Dumper(yaml.SafeDumper):
    pass


def _text_node(dumper: yaml.SafeDumper, text: str) -> yaml.ScalarNode:
    # These line breaks only survive a round trip when they are written as escapes.
    style = '"' if any(mark in text for mark in "\x85\u2028\u2029") else None
    return dumper.represent_scalar("tag:yaml.org,2002:str", text, style=style)


_Dumper.add_representer(str, _text_node)


def _flow(value: Any) -> str:
    """The value as YAML on one line, kept as written."""
    text = yaml.dump(
        value, Dumper=_Dumper, default_flow_style=True, width=1_000_000, allow_unicode=True, sort_keys=False
    )
    return text.removesuffix("\n").removesuffix("\n...")


def _pipeline_check(plan: _Plan, name: str, source: _Source, sources: _Sources, database: str) -> tuple[str, bool]:
    """The check file for one table, and whether it has keys."""
    copy = plan.copy
    table = plan.table
    columns: list[Column] = []
    primary: list[str] = []
    if database and table is None:
        sources.note(f"{copy.label} reads the database {database}: check that its query names that database.")
    elif database and table is not None and len(table) == 1:
        table = (database, *table)
        plan = replace(plan, bare=(False, *plan.bare) if plan.bare else ())
    if table is not None:
        table, columns, primary = sources.read(source, table, plan.bare)
    mapped = {given.casefold(): written for given, written in copy.mappings}
    rename = {given: written for given, written in copy.mappings if given.casefold() != written.casefold()}
    comments = list(plan.comments)
    ignore = list(plan.ignore)
    if copy.mappings and not copy.unreadable_mapping:
        written = {target.casefold() for target in mapped.values()}
        unmapped = [
            column.name
            for column in columns
            if column.name.casefold() not in mapped and column.name.casefold() not in written
        ]
        if unmapped:
            comments.append("The pipeline's column mapping leaves out the ignored columns.")
            ignore += unmapped
        elif not columns:
            comments.append("The pipeline maps columns. A source column that it leaves out is reported as missing.")

    # Upsert keys name the target's columns; a check file names the source's.
    back = {written.casefold(): given for given, written in copy.mappings}
    keys = [back.get(key.casefold(), key) for key in copy.upsert_keys] or primary
    left_out = {column.casefold() for column in ignore}
    # A key column that the Copy doesn't load can't be matched.
    unloaded = {key.casefold() for key in keys} - mapped.keys() if copy.mappings else set()
    if unloaded or any(key.casefold() in left_out for key in keys):
        keys = []

    values = {"connection": source.name}
    if table is None:
        values["query"] = plan.query or ""
    else:
        kind = (source.signed_in or source.spec).type
        values["table"] = _qualified(table, *_QUOTES.get(kind or "", ("[", "]")))
        if plan.condition:
            values["filter"] = plan.condition
    cutoff = _cutoff_column([column for column in columns if column.name.casefold() not in left_out])
    target = _qualified([part for part in (copy.schema, copy.table) if part], "`", "`")
    text = _check_file(name, values, target, keys, cutoff, rename=rename, ignore=ignore, comments=comments)
    return text, bool(keys)
