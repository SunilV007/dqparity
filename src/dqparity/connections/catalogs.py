"""The schemas, tables and primary keys of a database that dqparity can only copy.

Each answer is one query of the database's own catalog, whose rows are copied to the lakehouse. None of these queries
has been run on the database it is written for.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any, NamedTuple

from ..errors import ConfigError, ConnectionFailed
from ..model import ConnectionSpec
from .copied import query_rows


class _Catalog(NamedTuple):
    schemas: str  # gives table_schema
    # gives table_schema, table_name, key_column, key_position of one schema; {schema} is it as a constant
    tables: str


_ORACLE = _Catalog(
    "SELECT u.username AS table_schema FROM all_users u WHERE u.oracle_maintained = 'N' "
    "AND EXISTS (SELECT 1 FROM all_tables t WHERE t.owner = u.username)",
    "SELECT t.owner AS table_schema, t.table_name AS table_name, k.column_name AS key_column, "
    "k.position AS key_position FROM (SELECT owner, table_name FROM all_tables WHERE owner = {schema} "
    "UNION ALL SELECT owner, view_name FROM all_views WHERE owner = {schema}) t "
    "LEFT JOIN (SELECT c.owner, c.table_name, c.column_name, c.position FROM all_constraints p "
    "JOIN all_cons_columns c ON c.owner = p.owner AND c.constraint_name = p.constraint_name "
    "WHERE p.constraint_type = 'P' AND p.owner = {schema}) k "
    "ON k.owner = t.owner AND k.table_name = t.table_name",
)

_SNOWFLAKE = _Catalog(
    "SELECT DISTINCT table_schema AS table_schema FROM information_schema.tables "
    "WHERE table_schema <> 'INFORMATION_SCHEMA'",
    "SELECT table_schema AS table_schema, table_name AS table_name, '' AS key_column, 0 AS key_position "
    "FROM information_schema.tables WHERE table_schema = {schema}",
)

# The attributes of a primary key's index are its columns, numbered in key order.
_REDSHIFT = _Catalog(
    "SELECT DISTINCT CAST(table_schema AS varchar(256)) AS table_schema FROM information_schema.tables "
    "WHERE table_schema NOT IN ('information_schema', 'pg_catalog', 'pg_internal')",
    "SELECT CAST(t.table_schema AS varchar(256)) AS table_schema, CAST(t.table_name AS varchar(256)) AS table_name, "
    "k.key_column AS key_column, k.key_position AS key_position FROM information_schema.tables t "
    "LEFT JOIN (SELECT CAST(n.nspname AS varchar(256)) AS table_schema, CAST(c.relname AS varchar(256)) AS table_name, "
    "CAST(a.attname AS varchar(256)) AS key_column, CAST(a.attnum AS int) AS key_position "
    "FROM pg_catalog.pg_index i JOIN pg_catalog.pg_class c ON c.oid = i.indrelid "
    "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
    "JOIN pg_catalog.pg_attribute a ON a.attrelid = i.indexrelid "
    "WHERE i.indisprimary AND a.attnum > 0) k "
    "ON k.table_schema = t.table_schema AND k.table_name = t.table_name "
    "WHERE t.table_schema = {schema}",
)

_BIGQUERY = _Catalog(
    "SELECT schema_name AS table_schema FROM INFORMATION_SCHEMA.SCHEMATA",
    "SELECT t.table_schema AS table_schema, t.table_name AS table_name, k.column_name AS key_column, "
    "k.ordinal_position AS key_position FROM {dataset}.INFORMATION_SCHEMA.TABLES AS t "
    "LEFT JOIN (SELECT u.table_name, u.column_name, u.ordinal_position "
    "FROM {dataset}.INFORMATION_SCHEMA.TABLE_CONSTRAINTS AS c "
    "JOIN {dataset}.INFORMATION_SCHEMA.KEY_COLUMN_USAGE AS u "
    "ON u.constraint_name = c.constraint_name AND u.table_name = c.table_name "
    "WHERE c.constraint_type = 'PRIMARY KEY') AS k ON k.table_name = t.table_name",
)

_DB2 = _Catalog(
    "SELECT DISTINCT RTRIM(tabschema) AS table_schema FROM syscat.tables "
    "WHERE type IN ('T', 'V') AND tabschema NOT LIKE 'SYS%'",
    "SELECT RTRIM(t.tabschema) AS table_schema, t.tabname AS table_name, k.colname AS key_column, "
    "k.colseq AS key_position FROM syscat.tables t "
    "LEFT JOIN (SELECT c.tabschema, c.tabname, u.colname, u.colseq FROM syscat.tabconst c "
    "JOIN syscat.keycoluse u ON u.constname = c.constname AND u.tabschema = c.tabschema AND u.tabname = c.tabname "
    "WHERE c.type = 'P') k ON k.tabschema = t.tabschema AND k.tabname = t.tabname "
    "WHERE t.type IN ('T', 'V') AND t.tabschema = {schema}",
)

_TERADATA = _Catalog(
    "SELECT DISTINCT TRIM(DatabaseName) AS table_schema FROM dbc.TablesV WHERE TableKind IN ('T', 'O') "
    "AND DatabaseName NOT IN ('DBC', 'SYSLIB', 'SYSUDTLIB', 'SystemFe', 'TD_SYSFNLIB', 'Sys_Calendar')",
    "SELECT TRIM(t.DatabaseName) AS table_schema, TRIM(t.TableName) AS table_name, TRIM(k.ColumnName) AS key_column, "
    "k.ColumnPosition AS key_position FROM dbc.TablesV t "
    "LEFT JOIN (SELECT DatabaseName, TableName, ColumnName, ColumnPosition FROM dbc.IndicesV "
    "WHERE IndexType = 'K') k ON k.DatabaseName = t.DatabaseName AND k.TableName = t.TableName "
    "WHERE t.TableKind IN ('T', 'O', 'V') AND t.DatabaseName = {schema}",
)

_HANA = _Catalog(
    "SELECT DISTINCT schema_name AS table_schema FROM sys.tables "
    "WHERE schema_name <> 'SYS' AND schema_name <> 'SYSTEM' AND LEFT(schema_name, 4) <> '_SYS'",
    "SELECT t.schema_name AS table_schema, t.table_name AS table_name, k.column_name AS key_column, "
    "k.position AS key_position FROM (SELECT schema_name, table_name FROM sys.tables WHERE schema_name = {schema} "
    "UNION ALL SELECT schema_name, view_name AS table_name FROM sys.views WHERE schema_name = {schema}) t "
    "LEFT JOIN (SELECT schema_name, table_name, column_name, position FROM sys.constraints "
    "WHERE is_primary_key = 'TRUE' AND schema_name = {schema}) k "
    "ON k.schema_name = t.schema_name AND k.table_name = t.table_name",
)

_CATALOGS = {
    "Oracle": _ORACLE,
    "AmazonRdsForOracle": _ORACLE,
    "Snowflake": _SNOWFLAKE,
    "AmazonRedshift": _REDSHIFT,
    "GoogleBigQuery": _BIGQUERY,
    "Db2": _DB2,
    "Teradata": _TERADATA,
    "SapHana": _HANA,
}


def _catalog(connection: ConnectionSpec) -> _Catalog:
    found = _CATALOGS.get(connection.fabric_type or "")
    if found is None:
        raise ConfigError(
            f"{connection.name}: dqparity can't list the tables of a "
            f"{connection.fabric_type or 'database of this kind'} that it has to copy. "
            "Use pipeline=, or add the tables by hand."
        )
    return found


def _literal(connection: ConnectionSpec, text: str) -> str:
    if connection.fabric_type == "GoogleBigQuery":
        return "'" + text.replace("\\", "\\\\").replace("'", "\\'") + "'"
    return "'" + text.replace("'", "''") + "'"


def schemas_query(connection: ConnectionSpec) -> str:
    return _catalog(connection).schemas


def tables_query(connection: ConnectionSpec, schema: str) -> str:
    """The query for one schema's tables and primary keys."""
    dataset = "`" + schema.replace("\\", "\\\\").replace("`", "\\`") + "`"
    return _catalog(connection).tables.replace("{schema}", _literal(connection, schema)).replace("{dataset}", dataset)


Reader = Callable[[ConnectionSpec, str, str, Any], list[tuple[Any, ...]]]


def schemas(connection: ConnectionSpec, spark: Any, read: Reader = query_rows) -> list[str]:
    """The schemas that hold tables, as the catalog spells them."""
    try:
        rows = read(connection, schemas_query(connection), f"{connection.name}: schemas", spark)
    except ConnectionFailed as error:
        if _catalog(connection) is not _ORACLE:
            raise
        raise ConnectionFailed(
            f"{error} Listing Oracle's schemas needs Oracle 12c or later; on an older one, give source_schema=."
        ) from None
    return sorted({str(row[0]) for row in rows})


def tables(connection: ConnectionSpec, schema: str, spark: Any, read: Reader = query_rows) -> dict[str, list[str]]:
    """Every table and view of a schema with its primary key columns in key order, empty without one."""
    rows = read(connection, tables_query(connection, schema), f"{connection.name}: tables of {schema}", spark)
    found: dict[str, list[tuple[int, str]]] = {}
    for _, table, column, position in rows:
        keys = found.setdefault(str(table), [])
        if column:
            keys.append((int(position), str(column)))
    return {table: [column for _, column in sorted(keys)] for table, keys in found.items()}
