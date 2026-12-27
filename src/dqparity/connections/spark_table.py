"""A table or query in the current Spark session."""

from __future__ import annotations

from dataclasses import replace
from datetime import UTC, datetime, timedelta
from typing import Any

from ..config import split_name
from ..dialects.base import Dialect
from ..dialects.spark import SparkSql
from ..errors import ConnectionFailed, engine_message, mask_values
from ..model import Column, Family, Relation

_DIALECT = SparkSql()
# Spark reports CHAR and VARCHAR columns as strings and keeps the declared type here.
_DECLARED_TYPE = "__CHAR_VARCHAR_TYPE_STRING"

# Spark 3.5 stops at these when the file doesn't say which calendar it uses, as with files that a Fabric Copy wrote.
_OLD_DATES = (
    "Spark can't tell which calendar the table's old dates are in (dates before 1582-10-15, date-times before 1900). "
    "A Fabric Copy writes today's calendar. If one loaded this table, run this before the checks: "
    'spark.conf.set("spark.sql.parquet.datetimeRebaseModeInRead", "CORRECTED") and '
    'spark.conf.set("spark.sql.parquet.int96RebaseModeInRead", "CORRECTED").'
)


def _quoted(parts: tuple[str, ...]) -> str:
    return ".".join(_DIALECT.quote(part) for part in parts)


def _pinned(spark: Any, relation: Relation) -> Relation:
    """The relation at its latest version, so that every query reads the same data."""
    if relation.table is None or relation.version is not None:
        return relation
    name = _quoted(relation.table)
    try:
        version = spark.sql(f"DESCRIBE HISTORY {name} LIMIT 1").collect()[0]["version"]
        _ = spark.sql(f"SELECT * FROM {name} VERSION AS OF {version} LIMIT 0").schema
    except Exception:
        # Views and tables without history can't be pinned. A table that can't be read fails when its columns are.
        return relation
    return replace(relation, version=version)


class SparkSide:
    """A table or query read by Spark."""

    dialect: Dialect = _DIALECT

    def __init__(self, spark: Any, relation: Relation, label: str) -> None:
        self._spark = spark
        self.relation = _pinned(spark, relation)
        self.version = self.relation.version
        self.label = label

    def columns(self) -> list[Column]:
        try:
            schema = self._spark.sql(f"SELECT * FROM {self._source()} LIMIT 0").schema
        except Exception as error:
            plain = (
                "The table wasn't found. Check the schema and table name, and which lakehouse or catalog is current."
                if "TABLE_OR_VIEW_NOT_FOUND" in str(error)
                else "Spark couldn't read it."
            )
            raise ConnectionFailed(f"{self.label}: {plain} Spark said: {mask_values(engine_message(error))}") from None
        found = []
        for field in schema.fields:
            kind = self.dialect.parse_type(field.metadata.get(_DECLARED_TYPE) or field.dataType.simpleString())
            # A lakehouse string has no length, so it says nothing about how long its texts are.
            unlimited = kind.family in (Family.TEXT, Family.BINARY) and kind.length is None
            found.append(Column(field.name, replace(kind, widened=unlimited), field.nullable))
        return found

    def _source(self) -> str:
        """What goes after FROM."""
        if self.relation.table is None:
            return f"(\n{self.relation.query}\n) AS q"
        version = "" if self.version is None else f" VERSION AS OF {self.version}"
        return _quoted(self.relation.table) + version

    def now(self) -> datetime:
        micros = self.rows("SELECT unix_micros(current_timestamp()) AS now")[0][0]
        return datetime(1970, 1, 1, tzinfo=UTC) + timedelta(microseconds=micros)

    def rows(self, sql: str) -> list[tuple[Any, ...]]:
        try:
            return [tuple(row) for row in self._spark.sql(sql).collect()]
        except Exception as error:
            if "READ_ANCIENT_DATETIME" in str(error):
                raise ConnectionFailed(f"{self.label}: {_OLD_DATES}") from None
            raise

    def close(self) -> None:
        """The session belongs to the caller, so nothing is closed."""


def spark_tables(spark: Any, schema: str) -> list[str]:
    """The names of the tables and views in a schema, without temporary views."""
    rows = spark.sql(f"SHOW TABLES IN {_quoted(split_name(schema))}").collect()
    return sorted(row["tableName"] for row in rows if not row["isTemporary"])
