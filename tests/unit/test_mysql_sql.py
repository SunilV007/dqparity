"""The SQL the MySQL dialect writes. The servers themselves are tested in tests/live/test_mysql_sql.py."""

from __future__ import annotations

import re
from datetime import UTC, date, datetime, timedelta, timezone
from decimal import Decimal

import pytest

from dqparity.dialects import SparkSql, TSql, shared_encoding
from dqparity.dialects.mysql import MySql
from dqparity.errors import DQParityError
from dqparity.model import Column, ColumnType, Family, Field, How, Metric, Relation

MYSQL = MySql()


def number(native: str, whole_max: int, scale: int = 0) -> ColumnType:
    return ColumnType(Family.NUMBER, native, scale=scale, whole_max=whole_max)


def kind(family: Family, native: str, **details) -> ColumnType:
    return ColumnType(family, native, **details)


TYPES = [
    number("tinyint", 127),
    number("tinyint(1)", 127),
    number("tinyint unsigned", 255),
    number("smallint(6)", 32767),
    number("mediumint unsigned", 2**24 - 1),
    number("int(11)", 2**31 - 1),
    number("int(10) unsigned", 2**32 - 1),
    number("bigint", 2**63 - 1),
    number("bigint(20) unsigned", 2**64 - 1),
    number("bigint zerofill", 2**64 - 1),
    number("decimal(10,2)", 10**8 - 1, scale=2),
    number("decimal(65,30) unsigned zerofill", 10**35 - 1, scale=30),
    number("year(4)", 2155),
    number("year", 2155),
    kind(Family.BOOLEAN, "bit(1)"),
    kind(Family.OTHER, "bit(8)"),
    kind(Family.FLOAT, "float", six_digits=True),
    kind(Family.FLOAT, "float unsigned", six_digits=True),
    kind(Family.FLOAT, "float(7,3)", six_digits=True),
    kind(Family.FLOAT, "double"),
    kind(Family.FLOAT, "double(10,2)"),
    kind(Family.FLOAT, "double precision"),
    kind(Family.FLOAT, "real"),
    kind(Family.DATE, "date"),
    kind(Family.TIMESTAMP, "datetime"),
    kind(Family.TIMESTAMP, "datetime(6)", scale=6),
    kind(Family.TIMESTAMP, "datetime /* mariadb-5.3 */"),
    kind(Family.TIMESTAMP, "timestamp(3)", scale=3, instant=True, utc_only=True),
    kind(Family.TIME, "time(6)", scale=6),
    kind(Family.TEXT, "char(5)", length=5, fixed=True),
    kind(Family.TEXT, "varchar(40)", length=40),
    kind(Family.TEXT, "varchar(10) /*M!100301 COMPRESSED*/", length=10),
    kind(Family.TEXT, "tinytext", length=255),
    kind(Family.TEXT, "text", length=65535),
    kind(Family.TEXT, "longtext"),
    kind(Family.TEXT, "enum('a','B (c)','it''s')", length=5),
    kind(Family.TEXT, "set('x','yy')", length=4),
    kind(Family.TEXT, "json"),
    kind(Family.GUID, "uuid"),
    kind(Family.BINARY, "binary(4)", length=4),
    kind(Family.BINARY, "varbinary(300)", length=300),
    kind(Family.BINARY, "blob", length=65535),
    kind(Family.BINARY, "longblob"),
    kind(Family.OTHER, "geometry"),
    kind(Family.OTHER, "inet6"),
    kind(Family.OTHER, "vector(3)"),
]


@pytest.mark.parametrize("wanted", TYPES, ids=lambda wanted: wanted.native)
def test_parse_type(wanted):
    assert MYSQL.parse_type(wanted.native) == wanted


def field(native: str, how: How, name: str = "v") -> Field:
    return Field(Column(name, MYSQL.parse_type(native)), how)


FIELDS = [
    field("int", How(Family.NUMBER), "id"),
    field("decimal(18,2)", How(Family.NUMBER, scale=2), "amount"),
    field("varchar(20)", How(Family.NUMBER, scale=6), "typed"),
    field("varchar(40)", How(Family.TIMESTAMP, time_zone="Europe/Paris"), "moment"),
    field("float", How(Family.FLOAT, six_digits=True), "approx"),
    field("double", How(Family.FLOAT), "ratio"),
    field("char(5)", How(Family.TEXT, trim=True), "code"),
    field("date", How(Family.DATE), "born"),
    field("timestamp(6)", How(Family.TIMESTAMP), "stamped"),
    field("time(6)", How(Family.TIME), "at"),
    field("bit(1)", How(Family.BOOLEAN), "flag"),
    field("blob", How(Family.BINARY), "data"),
]
RELATION = Relation(table=("shop", "orders"), filter="id > 0 -- note")
METRICS = [Metric("rows"), *[Metric("nulls", f) for f in FIELDS], Metric("sum", FIELDS[1]), Metric("length", FIELDS[6])]


def queries(dialect: MySql) -> list[str]:
    return [
        dialect.totals_query(RELATION, METRICS),
        dialect.buckets_query(RELATION, FIELDS[:1], FIELDS, 7),
        dialect.buckets_query(RELATION, [], FIELDS, 7),
        dialect.hashes_query(RELATION, FIELDS[:1], FIELDS, 7, [1, 4], in_window="id < 5"),
        dialect.values_query(RELATION, FIELDS[:1], FIELDS, ["ab" * 32]),
    ]


@pytest.mark.parametrize("dialect", [MYSQL, MYSQL.using("utf-16le")], ids=lambda dialect: dialect.encoding)
def test_queries_mean_the_same_in_every_session(dialect):
    for query in queries(dialect):
        assert not re.search(r"ORDER BY|\bWITH\b|;", query)
        # Double quotes, backslashes and "||" depend on sql_mode, and MariaDB's ORACLE mode refuses "%".
        assert not re.search(r'["\\]|\|\||(?<!100)% ', query.replace("-- note", ""))
        assert query.count("-- note\n)") == 1


def test_names_and_constants_are_quoted():
    assert MYSQL.quote("a`b") == "`a``b`"
    assert MYSQL.literal("it's \\ é") == "_utf8mb4 X'69742773205c20c3a9'"
    assert MYSQL.literal(datetime(2026, 3, 8, 7, 30)) == "TIMESTAMP '2026-03-08 07:30:00'"
    assert MYSQL.literal(date(2026, 3, 8)) == "DATE '2026-03-08'"
    assert MYSQL.literal(Decimal("1E+2")) == "100"


def test_encodings():
    assert MYSQL.encoding == "utf-8"
    assert shared_encoding(MYSQL, SparkSql()) == "utf-8"
    assert shared_encoding(TSql(), MYSQL) == "utf-16le"
    assert "USING utf16le" in MYSQL.using("utf-16le")._hash("x")
    assert "USING utf8mb4" in MYSQL._hash("x")


def test_cutoff_on_a_timestamp_column_counts_seconds():
    column = Column("at", MYSQL.parse_type("timestamp"))
    for moment in (
        datetime(1970, 1, 2, tzinfo=UTC),
        datetime(1970, 1, 2, 1, tzinfo=timezone(timedelta(hours=1))),
    ):
        assert MYSQL.before(column, moment) == "IFNULL(UNIX_TIMESTAMP(`at`), 0) < 86400"
        assert MYSQL.since(column, moment) == "UNIX_TIMESTAMP(`at`) >= 86400"


def test_cutoff_on_other_columns():
    column = Column("at", MYSQL.parse_type("datetime"))
    assert MYSQL.before(column, datetime(2026, 1, 1)) == "(`at` < TIMESTAMP '2026-01-01 00:00:00' OR `at` IS NULL)"
    assert MYSQL.since(column, date(2026, 1, 1)) == "`at` >= DATE '2026-01-01'"
    text = Column("at", MYSQL.parse_type("varchar(30)"))
    assert "REGEXP" in MYSQL.since(text, datetime(2026, 1, 1))


def test_a_timestamp_column_cant_be_read_in_a_time_zone():
    with pytest.raises(DQParityError, match="Leave time_zone out"):
        MYSQL.typed(field("timestamp", How(Family.TIMESTAMP, time_zone="Europe/Paris")))


def test_a_float_column_is_read_as_clients_get_it():
    assert MYSQL.typed(field("float", How(Family.FLOAT, six_digits=True))) == "(CAST(`v` AS CHAR) + 0e0)"
    assert MYSQL.typed(field("double", How(Family.FLOAT))) == "(`v` + 0e0)"
    assert MYSQL.typed(field("double(10,5)", How(Family.FLOAT))) == "(CAST(`v` AS CHAR) + 0e0)"
    for native in ("double", "float(7,3)", "varchar(20)"):
        assert "ROUND(" in MYSQL.typed(field(native, How(Family.FLOAT, six_digits=True)))


def test_both_hashes_of_a_row_are_calculated_once_without_keys():
    without = MYSQL.buckets_query(RELATION, [], FIELDS, 7)
    assert without.count("SHA2(") == 1
    assert "LIMIT" in without
    assert "LIMIT" not in MYSQL.buckets_query(RELATION, FIELDS[:1], FIELDS, 7)
    assert "LIMIT" not in MYSQL.hashes_query(RELATION, [], FIELDS, 7, [1])


def test_chosen_buckets_are_one_character_each():
    assert "SUBSTRING('0100100', MOD(" in MYSQL.hashes_query(RELATION, FIELDS[:1], FIELDS, 7, [1, 4])
