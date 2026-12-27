"""Keeps the results of every run in Delta tables."""

from __future__ import annotations

import json
import re
import time
from datetime import UTC, datetime
from typing import Any

from .config import split_name
from .model import RunResult, Status, TableResult

Row = tuple[Any, ...]

_SCHEMAS = {
    "runs": (
        "run_id string, started_at timestamp, finished_at timestamp, status string, tables int, failed int, "
        "platform string, workspace string, notebook string, run_ref string, package_version string"
    ),
    "checks": (
        "run_id string, checked_at timestamp, table_name string, source string, target string, check_name string, "
        "status string, message string, tolerance string, cutoff string, source_version bigint, "
        "target_version bigint, rechecked boolean, not_compared string, seconds double, source_sql string, "
        "target_sql string"
    ),
    "measures": (
        "run_id string, checked_at timestamp, table_name string, check_name string, column_name string, "
        "metric string, status string, source_value string, target_value string, difference string, message string"
    ),
    "mismatches": (
        "run_id string, checked_at timestamp, table_name string, kind string, keys string, column_name string, "
        "source_value string, target_value string, reason string"
    ),
}


_WAITS = (1.0, 2.0, 4.0)
# What Delta says when another run got there first. Stack traces mention "concurrent" too, so the word isn't enough.
_COLLISION = re.compile(
    r"Concurrent(Append|Delete|Write|Transaction)|concurrent (update|transaction)|"
    r"(METADATA|PROTOCOL)_?CHANGED|DELTA_CONCURRENT|already[ _]exists",
    re.IGNORECASE,
)


def _utc(moment: datetime) -> datetime:
    # Spark reads a datetime without a zone as local time, so every timestamp is handed over with one.
    return moment.astimezone(UTC)


def _run_row(run: RunResult) -> Row:
    failed = sum(table.status in (Status.FAIL, Status.ERROR) for table in run.tables)
    return (
        run.run_id,
        _utc(run.started_at),
        _utc(run.finished_at),
        run.status.value,
        len(run.tables),
        failed,
        run.platform,
        run.workspace,
        run.notebook,
        run.run_ref,
        run.package_version,
    )


def _check_rows(run_id: str, table: TableResult) -> list[Row]:
    not_compared = json.dumps(dict(table.not_compared), ensure_ascii=False) if table.not_compared else None
    return [
        (
            run_id,
            _utc(table.finished_at),
            table.name,
            table.source,
            table.target,
            check.check,
            check.status.value,
            check.message,
            check.tolerance,
            table.cutoff,
            table.source_version,
            table.target_version,
            table.rechecked,
            not_compared,
            float(check.seconds),
            check.source_sql,
            check.target_sql,
        )
        for check in table.checks
    ]


def _measure_rows(run_id: str, table: TableResult) -> list[Row]:
    return [
        (
            run_id,
            _utc(table.finished_at),
            table.name,
            check.check,
            measure.column,
            measure.metric,
            measure.status.value,
            measure.source_value,
            measure.target_value,
            measure.difference,
            measure.message,
        )
        for check in table.checks
        for measure in check.measures
    ]


def _mismatch_rows(run_id: str, table: TableResult) -> list[Row]:
    return [
        (
            run_id,
            _utc(table.finished_at),
            table.name,
            mismatch.kind,
            json.dumps(mismatch.keys, ensure_ascii=False),
            mismatch.column,
            mismatch.source_value,
            mismatch.target_value,
            mismatch.reason,
        )
        for mismatch in table.mismatches
    ]


def result_tables(run: RunResult) -> dict[str, tuple[str, list[Row]]]:
    """What one run adds: for each results table, its schema and new rows."""
    per_table = {"checks": _check_rows, "measures": _measure_rows, "mismatches": _mismatch_rows}
    rows = {"runs": [_run_row(run)]}
    for kind, build in per_table.items():
        rows[kind] = [row for table in run.tables for row in build(run.run_id, table)]
    return {kind: (schema, rows[kind]) for kind, schema in _SCHEMAS.items()}


def _quoted(name: str) -> str:
    return "`" + name.replace("`", "``") + "`"


def _ensure_schema(spark: Any, parts: tuple[str, ...]) -> None:
    """Create the schema if it is missing. Some lakehouses have no schemas, so existing ones are left alone."""
    if len(parts) == 1 and parts[0].lower() == spark.catalog.currentDatabase().lower():
        return
    name = ".".join(map(_quoted, parts))
    if not spark.catalog.databaseExists(name):
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {name}")


def _append(frame: Any, name: str) -> None:
    """Append to a Delta table, trying again when another run was writing or creating it at the same moment."""
    for wait in (*_WAITS, None):
        try:
            frame.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(name)
            return
        except Exception as error:
            if wait is None or not _COLLISION.search(str(error)):
                raise
            time.sleep(wait)


def save(run: RunResult, spark: Any, schema: str | None, prefix: str) -> str:
    """Append a run to the results tables, creating them if needed. Returns the name prefix written to."""
    parts = split_name(schema) if schema else ()
    if parts:
        _ensure_schema(spark, parts)
    # The run's own row goes last, so that a run listed there has all its details.
    for kind, (columns, rows) in reversed(result_tables(run).items()):
        name = ".".join(map(_quoted, (*parts, prefix + kind)))
        _append(spark.createDataFrame(rows, columns), name)
    return ".".join((*parts, prefix))
