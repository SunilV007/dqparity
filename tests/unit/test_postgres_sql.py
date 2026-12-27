"""The SQL the PostgreSQL dialect writes. PostgreSQL itself is tested in tests/live."""

from __future__ import annotations

import re
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal

import pytest

from dqparity.dialects.base import shared_encoding
from dqparity.dialects.postgres import PostgresSql
from dqparity.dialects.spark import SparkSql
from dqparity.dialects.tsql import TSql
from dqparity.model import Column, ColumnType, Family, Field, How, Metric, Relation

DIALECT = PostgresSql()

TYPES = {
    "smallint": ColumnType(Family.NUMBER, "smallint", whole_max=2**15 - 1),
    "integer": ColumnType(Family.NUMBER, "integer", whole_max=2**31 - 1),
    "bigint": ColumnType(Family.NUMBER, "bigint", whole_max=2**63 - 1),
    # A domain arrives as its base type.
    "numeric": ColumnType(Family.NUMBER, "numeric", scale=6),
    "numeric(10,2)": ColumnType(Family.NUMBER, "numeric(10,2)", scale=2, whole_max=10**8 - 1),
    "numeric(5,-2)": ColumnType(Family.NUMBER, "numeric(5,-2)", whole_max=10**7 - 1),
    "numeric(3,5)": ColumnType(Family.NUMBER, "numeric(3,5)", scale=5, whole_max=0),
    "numeric(1000,500)": ColumnType(Family.NUMBER, "numeric(1000,500)", scale=500),
    "money": ColumnType(Family.NUMBER, "money", scale=2, whole_max=92233720368547758),
    "real": ColumnType(Family.FLOAT, "real"),
    "double precision": ColumnType(Family.FLOAT, "double precision"),
    "boolean": ColumnType(Family.BOOLEAN, "boolean"),
    "date": ColumnType(Family.DATE, "date"),
    "timestamp without time zone": ColumnType(Family.TIMESTAMP, "timestamp without time zone", scale=6),
    "timestamp(3) without time zone": ColumnType(Family.TIMESTAMP, "timestamp(3) without time zone", scale=3),
    "timestamp with time zone": ColumnType(Family.TIMESTAMP, "timestamp with time zone", scale=6, instant=True),
    "timestamp(0) with time zone": ColumnType(Family.TIMESTAMP, "timestamp(0) with time zone", instant=True),
    "time without time zone": ColumnType(Family.TIME, "time without time zone", scale=6),
    "time(2) without time zone": ColumnType(Family.TIME, "time(2) without time zone", scale=2),
    "character varying(20)": ColumnType(Family.TEXT, "character varying(20)", length=20),
    "character varying": ColumnType(Family.TEXT, "character varying"),
    "character(5)": ColumnType(Family.TEXT, "character(5)", length=5, fixed=True),
    "bpchar": ColumnType(Family.TEXT, "bpchar", fixed=True),
    # An enum is reported as "enum", whatever it is called.
    **{
        name: ColumnType(Family.TEXT, name)
        for name in ("text", "name", "json", "jsonb", "xml", "inet", "cidr", "macaddr", "citext", "enum")
    },
    "public.citext": ColumnType(Family.TEXT, "public.citext"),
    "uuid": ColumnType(Family.GUID, "uuid"),
    "bytea": ColumnType(Family.BINARY, "bytea"),
}


def test_parse_type():
    assert {native: DIALECT.parse_type(native) for native in TYPES} == TYPES


@pytest.mark.parametrize(
    "native",
    [
        "integer[]",
        "numeric(10,2)[]",
        "character varying(20)[]",
        "timestamp without time zone[]",
        "time with time zone",
        "time(3) with time zone",
        "interval",
        "interval(3)",
        "bit(3)",
        "bit varying(5)",
        "int4range",
        "tstzrange",
        "point",
        "polygon",
        "macaddr8",
        "tsvector",
        "oid",
        '"char"',
        "mood",
        '"My Schema"."Text"',
    ],
)
def test_other_types(native):
    assert DIALECT.parse_type(native) == ColumnType(Family.OTHER, native)


def test_only_utf_8():
    assert (DIALECT.encodings, DIALECT.encoding) == (("utf-8",), "utf-8")
    assert shared_encoding(DIALECT, SparkSql()) == shared_encoding(TSql(), DIALECT) == "utf-8"
    with pytest.raises(ValueError):
        DIALECT.using("utf-16le")


def test_quote():
    assert DIALECT.quote("a]b`c'd\"e\\f") == '"a]b`c\'d""e\\f"'


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("it's", "'it''s'"),
        ("it's a \\ test", "E'it''s a \\\\ test'"),
        (datetime(2026, 12, 24, 17, 45), "TIMESTAMP '2026-12-24 17:45:00'"),
        (datetime(2026, 12, 24, 17, 45, tzinfo=timezone(timedelta(hours=1))), "TIMESTAMPTZ '2026-12-24 16:45:00+00'"),
        (date(2026, 12, 24), "DATE '2026-12-24'"),
        (Decimal("1E+3"), "1000"),
    ],
)
def test_literal(value, expected):
    assert DIALECT.literal(value) == expected


def field(native: str, how: How, name: str = "v") -> Field:
    return Field(Column(name, DIALECT.parse_type(native)), how)


@pytest.mark.parametrize("trim", [False, True])
def test_an_enum_is_cast_to_text(trim):
    enum = field("enum", How(Family.TEXT, trim=trim))
    expected = """rtrim("v"::text, ' ')""" if trim else '"v"::text'
    assert DIALECT.typed(enum) == DIALECT.text(enum) == expected
    totals = DIALECT.totals_query(Relation(table=("t",)), [Metric("length", enum)])
    assert totals == f'SELECT SUM(octet_length({expected})) AS m0 FROM "t"'


@pytest.mark.parametrize("native", ["real", "double precision", "text"])
def test_six_digits(native):
    exact, rounded = (field(native, How(Family.FLOAT, six_digits=six)) for six in (False, True))
    assert "to_char(" not in DIALECT.typed(exact)
    assert "'9.99999EEEE')::float8" in DIALECT.typed(rounded)
    assert DIALECT.typed(rounded) in DIALECT.text(rounded)


FIELDS = [
    field("bigint", How(Family.NUMBER), "id"),
    field("numeric(18,2)", How(Family.NUMBER, scale=2), "amount"),
    field("text", How(Family.TIMESTAMP), "seen"),
    field("timestamp with time zone", How(Family.TIMESTAMP, time_zone="Asia/Kolkata"), "at"),
    field("double precision", How(Family.FLOAT), "ratio"),
]
TABLE = Relation(table=("sales", "orders"), filter="region = 'north' -- one of them")


def queries(keys: int) -> dict[str, str]:
    return {
        "buckets": DIALECT.buckets_query(TABLE, FIELDS[:keys], FIELDS, 10),
        "hashes": DIALECT.hashes_query(TABLE, FIELDS[:keys], FIELDS, 10, [1], "id < 5"),
        "values": DIALECT.values_query(TABLE, FIELDS[:keys], FIELDS, ["AB" * 32]),
        "totals": DIALECT.totals_query(TABLE, [Metric("rows"), Metric("sum", FIELDS[1]), Metric("max", FIELDS[4])]),
    }


@pytest.mark.parametrize("keys", [0, 1])
def test_queries_can_be_derived_tables(keys):
    for sql in queries(keys).values():
        bare = re.sub(r"'(?:[^']|'')*'|--[^\n]*", "", sql)
        assert ";" not in bare
        assert not re.search(r"\b(ORDER BY|LIMIT|WITH)\b", bare.replace("WITH TIME", ""))
        assert sql.startswith("SELECT ")


@pytest.mark.parametrize("keys", [0, 1])
def test_no_literal_depends_on_standard_conforming_strings(keys):
    """A backslash in a plain literal means something else when the setting is off."""
    for sql in queries(keys).values():
        for prefix, literal in re.findall(r"(E?)('(?:[^']|'')*')", sql):
            assert prefix or "\\" not in literal


def test_a_hash_is_named_once():
    """PostgreSQL calculates it again for every use of its name."""
    buckets = queries(1)["buckets"]
    assert (buckets.count("(kh, "), buckets.count("(rh, "), buckets.count("sha256(")) == (1, 1, 2)
    assert queries(0)["buckets"].count("sha256(") == 1


def test_wide_rows_are_nested():
    fields = [field("text", How(Family.TEXT), f"c{i}") for i in range(250)]
    text = DIALECT._row_text(fields)
    assert text.count("concat_ws(") == 4
    assert text.count("coalesce(") == 250


def test_exact_numbers_come_back_as_text():
    totals = queries(0)["totals"]
    assert "::text AS m1" in totals
    assert "to_char(MAX(" in totals


def test_values_query_takes_only_hex():
    with pytest.raises(ValueError):
        DIALECT.values_query(TABLE, FIELDS[:1], FIELDS, ["'; --"])
