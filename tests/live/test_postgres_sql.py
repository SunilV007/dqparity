"""PostgreSQL has to give the same text and hashes as the plain Python reference, and as Spark.

Everything is created in a schema of its own, which is dropped at the end.
"""

from __future__ import annotations

import math
import random
import struct
import uuid
from datetime import UTC, date, datetime, time, timedelta
from decimal import Decimal

import pytest
import reference

from dqparity.compare import choose, normalise
from dqparity.dialects import SparkSql
from dqparity.dialects.postgres import PostgresSql
from dqparity.model import Column, Family, Field, How, Metric, Relation

pytestmark = pytest.mark.live

DIALECT = PostgresSql()
RANDOM = random.Random(20261226)


class Is:
    """A comparison text that the reference can't work out from a stored value."""

    def __init__(self, text: str) -> None:
        self.text = text


# A value is a pair: the SQL constant that stores it, and what Python says is stored.
Value = tuple[str, object]
NULL: Value = ("NULL", None)


def text(value: str) -> Value:
    """Given as UTF-8 bytes, so that no escaping can change it."""
    return f"convert_from(decode('{value.encode().hex()}', 'hex'), 'UTF8')", value


def number(value: str) -> Value:
    return f"'{value}'", Decimal(value)


def integer(value: int) -> Value:
    return f"'{value}'", value


def odd(literal: str, expected: str) -> Value:
    return f"'{literal}'", Is(expected)


def real(value: float) -> Value:
    return f"'{value!r}'", value


def single(value: float) -> Value:
    stored = struct.unpack("f", struct.pack("f", value))[0]
    return f"'{stored!r}'", stored


def day(value: str) -> Value:
    return f"'{value}'", date.fromisoformat(value)


def moment(value: str) -> Value:
    return f"'{value}'", datetime.fromisoformat(value)


def clock(value: str) -> Value:
    return f"'{value}'", time.fromisoformat(value)


def binary(value: bytes) -> Value:
    return f"decode('{value.hex()}', 'hex')", value


def guid(value: str) -> Value:
    return f"'{value}'", uuid.UUID(value)


def read_as(value: str, expected: str) -> Value:
    """Stored text and the comparison text it must give."""
    return text(value)[0], Is(expected)


def micros(*when: int) -> str:
    """The comparison text of a date and time."""
    return str((datetime(*when) - datetime(1970, 1, 1)) // timedelta(microseconds=1))


@pytest.fixture(scope="module")
def schema(postgres):
    name = f"pgd_{uuid.uuid4().hex[:12]}"
    postgres.execute(f"CREATE SCHEMA {name}")
    postgres.execute(f"CREATE TYPE {name}.mood AS ENUM ('sad', 'Happy and \u00e9')")
    postgres.execute(f"CREATE DOMAIN {name}.price AS numeric(12,2)")
    yield name
    postgres.execute(f"DROP SCHEMA {name} CASCADE")


def types_of(server, table: str) -> list[Column]:
    """The columns as the connection will report them: format_type, "enum" for enums and a domain's base type."""
    found = server.rows(
        "SELECT a.attname, CASE WHEN COALESCE(b.typtype, t.typtype) = 'e' THEN 'enum' "
        "WHEN t.typtype = 'd' THEN format_type(t.typbasetype, t.typtypmod) "
        "ELSE format_type(a.atttypid, a.atttypmod) END "
        "FROM pg_attribute a JOIN pg_type t ON t.oid = a.atttypid LEFT JOIN pg_type b ON b.oid = t.typbasetype "
        f"WHERE a.attrelid = {DIALECT.literal(table)}::regclass AND a.attnum > 0 ORDER BY a.attnum"
    )
    return [Column(name, DIALECT.parse_type(native)) for name, native in found]


def table_name(relation: Relation) -> str:
    return ".".join(DIALECT.quote(part) for part in relation.table)


def make_table(server, schema: str, columns: dict[str, str], rows: list[tuple[Value, ...]]) -> Relation:
    relation = Relation(table=(schema, f"t_{uuid.uuid4().hex[:16]}"))
    kinds = [kind.format(schema=schema) for kind in columns.values()]
    definitions = ", ".join(f"{DIALECT.quote(name)} {kind}" for name, kind in zip(columns, kinds, strict=True))
    server.execute(f"CREATE TABLE {table_name(relation)} ({definitions})")
    for start in range(0, len(rows), 100):
        values = ", ".join(
            "(" + ", ".join(f"CAST({sql} AS {kind})" for (sql, _), kind in zip(row, kinds, strict=True)) + ")"
            for row in rows[start : start + 100]
        )
        server.execute(f"INSERT INTO {table_name(relation)} VALUES {values}")
    return relation


def stored_table(server, schema: str, kind: str, values: list[Value]) -> tuple[Relation, Column]:
    rows = [(integer(index), value) for index, value in enumerate(values)]
    relation = make_table(server, schema, {"id": "integer", "v": kind}, rows)
    return relation, types_of(server, table_name(relation))[1]


def text_query(relation: Relation, column: Column, how: How) -> str:
    return f"SELECT id, {DIALECT.text(Field(column, how))} AS t FROM {table_name(relation)}"


def texts(server, relation: Relation, column: Column, count: int, how: How) -> list[str | None]:
    found = dict(server.rows(text_query(relation, column, how)))
    return [found[index] for index in range(count)]


def expected(values: list[Value], how: How) -> list[str | None]:
    return [value.text if isinstance(value, Is) else reference.comparison_text(value, how) for _, value in values]


def around(value: float) -> list[float]:
    return [math.nextafter(value, -math.inf), value, math.nextafter(value, math.inf)]


SMALLEST_NORMAL = 2.2250738585072014e-308
DOUBLES = [
    NULL,
    *[
        real(x)
        for power in (-1022, -10, -3, -1, 0, 1, 2, 3, 10, 52, 53, 1023)
        for x in around(2.0**power)
        if abs(x) >= SMALLEST_NORMAL
    ],
    *[real(x) for x in (-8.0, -0.125, 1e300, -1e300, 1.7976931348623157e308, 0.0, -0.0, 0.1, -0.1, 5e-324)],
    *[real(x) for x in (math.inf, -math.inf, math.nan)],
    *[real(RANDOM.uniform(-1, 1) * 10.0 ** RANDOM.randint(-300, 300)) for _ in range(100)],
]


def no_decimal(value: float) -> Value:
    return f"'{value!r}'", Is("?" + reference.float_bits(value))


ANY_SCALE = [
    NULL,
    *[real(x) for x in (0.0, -0.0, 0.1, 1.005, -2.675, 123456789012.34, -9999999999.99, 1e-7, -1e-12, 5e-324)],
    *[real(x) for x in (100.0, 1e15, 1000000.0, 999999.999999, 1234567890123456.0, 9007199254740991.0)],
    *[real(x) for x in (12345678901234.56, 1.0000005, 1234567890123456789.0, 9.871243190953563e19)],
]
# At scale 6, where 1e32 is the first that a decimal(38,6) can't hold.
AT_SCALE_6 = [
    *[no_decimal(x) for x in (1e300, -1e300, math.nan, math.inf, -math.inf, 1e32, -1e32)],
    real(math.nextafter(1e32, 0.0)),
    *[real(x) for power in (-3, 0, 10, 52, 53, 63) for x in around(2.0**power)],
]
MEASURES = [
    *ANY_SCALE,
    *AT_SCALE_6,
    *[real(round(RANDOM.uniform(-1e12, 1e12), 2)) for _ in range(60)],
    *[real(RANDOM.uniform(-1, 1) * 10.0 ** RANDOM.randint(-8, 9)) for _ in range(150)],
    *[real(RANDOM.uniform(-1, 1) * 10.0 ** RANDOM.randint(9, 30)) for _ in range(100)],
]
SINGLES = [
    NULL,
    *[single(x) for x in (0.1, -0.1, 1.5, 1.2e-38, 16777216.0, -8.0, 0.125, 123456.789, 0.0)],
]
ODD_SINGLES = [single(3.4e38), *[real(x) for x in (math.nan, math.inf, -math.inf)]]
UNICODE = ["", " ", "a", "a ", " a", "A", "\u00e9", "e\u0301", "\U0001f600", "a\U0001f468\u200d\U0001f469b"]
UNICODE += ["\u4e2d\u6587", "?", "NULL", "\x1e", "\x1f", "it's", 'say "x"', "back\\slash", "tab\there", "line\nbreak"]
UNICODE += ["cr\r\nlf", "\\x41", "%s", "\u0661\u0662", "\ufffd"]
STRINGS = [NULL, *[text(value) for value in UNICODE], text("x" * 10000)]
UNCONVERTIBLE = [
    NULL,
    *[text(v) for v in ("", " ", "N/A", "abc", "?", "1,000", "$5", "--1", "1.2.3", ".", "+", "-", "1e", "e5")],
    *[text(v) for v in ("NaN", "Infinity", "-inf", "0x1A", "1_000", "1\n", "\t1", "1 2", "+.e1")],
]
NUMERIC_TEXT = [text(v) for v in ("12.5", "-7", "+8", ".25", "9.", " 42 ", "0", "-0", "123456789012345678.123456")]
# The reference reads no exponent in a number, Spark and this dialect do. Other digits than 0 to 9 are refused.
EXPONENT_TEXT = [
    read_as("1e5", "100000.000000"),
    read_as(" -2.5E-3 ", "-0.002500"),
    read_as("1e-400", "0.000000"),
    read_as("-1e-400", "0.000000"),
    read_as("1e999", "?1e999"),
    read_as("1e1000", "?1e1000"),
    read_as("\u0661\u0662", "?\u0661\u0662"),
]
NINES = "9" * 32
LIMIT_TEXT = [
    text(v) for v in (f"{NINES}.999999", f"{NINES}.9999994", f"{NINES}.9999995", f"-{NINES}.9999995", "1" + "0" * 32)
]
BOOLEAN_TEXT = [
    NULL,
    *[text(v) for v in ("", "2", "-", "maybe", "1", "0", "true", "FALSE", "Yes", "n", " t ", "t\n", "\ttrue", "on")],
]
FLOAT_TEXT = [
    *UNCONVERTIBLE,
    *[text(v) for v in ("0.1", "-8", "0.125", "1e300", " 2.5 ", "1e999", "-1e999", "1e-400", "-0", "5e-324")],
    *[text(v) for v in ("2.2250738585072014e-308", "2.2250738585072011e-308", "1.7976931348623157e308")],
    *[text(v) for v in ("1.7976931348623159e308", "0.1000000000000000055511151231257827", "9007199254740993")],
    read_as("\u0661\u0662", "?\u0661\u0662"),
]


def to_six_digits(value: float) -> str:
    return reference.float_bits(float(f"{value:.5e}"))


SIX = How(Family.FLOAT, six_digits=True)
# Near halfway, a carry into another digit, the ends of the range and what has no digits at all. No exact ties: MySQL
# and Python may round those differently.
SIX_DIGIT_VALUES = [0.1, -0.1, 1.0000005, 123456.75, 1234565.25, 999999.75, 16777216.0, 3.4e38, 1.2e-38, 0.0, -0.0]
SIX_DIGIT_VALUES += [1.7976931348623157e308, -1.7976931348623157e308, SMALLEST_NORMAL, 5e-324, math.nan]
SIX_DIGIT_VALUES += [
    math.inf,
    -math.inf,
    *[RANDOM.uniform(-1, 1) * 10.0 ** RANDOM.randint(-30, 30) for _ in range(200)],
]


def six_digit_doubles() -> list[Value]:
    return [NULL, *[(f"'{v!r}'", Is(to_six_digits(v))) for v in SIX_DIGIT_VALUES]]


def six_digit_singles() -> list[Value]:
    stored = [single(v) for v in SIX_DIGIT_VALUES if abs(v) <= 3.4e38 and not 0 < abs(v) < 1.2e-38]
    return [NULL, *[(literal, Is(to_six_digits(value))) for literal, value in stored]]


SIX_DIGIT_TEXT = [
    NULL,
    *[read_as(v, to_six_digits(float(v))) for v in ("0.1", " 123456.789 ", "1.00000049", "-0", "1e999", "1e-400")],
    *[read_as(v, f"?{v}") for v in ("", "NaN", "abc")],
]

DATES = [NULL, *[day(v) for v in ("0001-01-01", "1582-10-10", "1969-12-31", "1970-01-01", "9999-12-31")]]
INFINITE = [odd("infinity", "?infinity"), odd("-infinity", "?-infinity")]
# 15 March of the year 44 BC, which Python can't hold: 400 years later, less the days in 400 years.
BEFORE_YEAR_ONE = (date(357, 3, 15) - date(1970, 1, 1)).days - 146097
CLOCKS = [
    NULL,
    moment("2026-03-08T02:30:00"),
    moment("2026-03-08T07:30:00"),
    moment("0001-01-01T00:00:00"),
    moment("9999-12-31T23:59:59.999999"),
    moment("1969-12-31T23:59:59.999999"),
    moment("1970-01-01T00:00:00.000001"),
    moment("1970-01-01T00:00:00"),
    moment("1999-12-31T23:59:59.999999"),
]
INSTANTS = [
    NULL,
    moment("2026-03-08T02:30:00.123456+00:00"),
    moment("2026-03-08T07:30:00-05:00"),
    moment("2026-03-08T07:30:00+05:30"),
    moment("2026-11-01T06:30:00+00:00"),
    moment("1969-12-31T23:59:59.999999+14:00"),
    moment("1970-01-01T00:00:00-14:00"),
    moment("1800-01-01T00:00:00+00:00"),
]
EDGE_INSTANTS = [moment("0001-01-02T00:00:00+00:00"), moment("9999-12-30T00:00:00+00:00")]
TIMES = [NULL, *[clock(v) for v in ("00:00:00", "00:00:00.000001", "12:34:56.5", "23:59:59.999999")]]
GUIDS = [NULL, *[guid(v) for v in ("0F8FAD5B-D9CB-469F-A165-70867728950E", "00000000-0000-0000-0000-000000000000")]]
GUID_TEXT = [
    NULL,
    *[text(v) for v in ("0F8FAD5B-D9CB-469F-A165-70867728950E", "0f8fad5b-d9cb-469f-a165-70867728950f  ", "", "x ")],
]
BINARIES = [NULL, *[binary(v) for v in (b"", b"\x00", b"\x00\x00", b"\xff\x10", bytes(range(256)), b"\xab" * 9000)]]

# (text, the date and time it stands for, in UTC when it ends in an offset).
MOMENTS = [
    ("2024-05-06 07:08:09.1234571 -08:00", (2024, 5, 6, 15, 8, 9, 123457)),
    ("2024-05-06 20:38:09.1234579 +05:30", (2024, 5, 6, 15, 8, 9, 123457)),
    ("2024-05-06T20:38:09.123457+0530", (2024, 5, 6, 15, 8, 9, 123457)),
    ("2024-05-06T15:08:09.123457Z", (2024, 5, 6, 15, 8, 9, 123457)),
    ("2024-05-06 15:08:09 Z", (2024, 5, 6, 15, 8, 9)),
    ("  2024-05-06 07:08:09.1234571 -08:00   ", (2024, 5, 6, 15, 8, 9, 123457)),
    ("2024-05-06 07:08:09.1234571", (2024, 5, 6, 7, 8, 9, 123457)),
    ("2024-05-06 07:08:09.9999999", (2024, 5, 6, 7, 8, 9, 999999)),
    ("2024-05-06T07:08:09", (2024, 5, 6, 7, 8, 9)),
    ("2024-05-06 07:08   ", (2024, 5, 6, 7, 8)),
    ("2024-05-06T07:08", (2024, 5, 6, 7, 8)),
    ("  2024-05-06", (2024, 5, 6)),
    ("2024-02-29", (2024, 2, 29)),
    ("2000-02-29", (2000, 2, 29)),
    ("2024-04-30", (2024, 4, 30)),
    ("1969-12-31 23:59:59.9999999 +00:00", (1969, 12, 31, 23, 59, 59, 999999)),
    ("1969-12-31 16:00:00 -08:00", (1970, 1, 1)),
    ("1899-07-01 12:00:00 +14:00", (1899, 6, 30, 22)),
    ("1582-10-10 12:00:00 -14:00", (1582, 10, 11, 2)),
    ("0001-01-01 01:00:00 +01:00", (1, 1, 1)),
    ("9999-12-31 23:59:59.9999999 +00:00", (9999, 12, 31, 23, 59, 59, 999999)),
    ("9999-12-31 15:59:59 -08:00", (9999, 12, 31, 23, 59, 59)),
    ("9999-12-31 23:59:59.9999999", (9999, 12, 31, 23, 59, 59, 999999)),
]
UNREADABLE_MOMENTS = [
    *["", " ", "N/A", "Z", "+05:30", "-0800", "2024-05-06 +05:30", "2024-05-06Z", "2024-05-06 -0800"],
    *["2024-05-06 07:08+05:30", "2024-05-06 07:08Z", "2024-05-06 07 +05:30", "07:08:09 -08:00"],
    *["2024-05-06 07:08:09 America/New_York", "2024-05-06 07:08:09 UTC", "2024-05-06 07:08:09 GMT+1"],
    *["2024-05-06 07:08:09 -08", "2024-05-06 07:08:09 +5:30", "2024-05-06 07:08:09z", "2024-05-06 07:08:09 +15:00"],
    *["2024-05-06 07:08:09 +14:30", "2024-05-06 07:08:09 +05:60", "2024-05-06 07:08:09 -08:00 x"],
    *["2024-05-06 07:08:09.", "2024-05-06 07:08:09.12345678", "2024-05-06 07:08:09:123", "2024-05-06 24:00:00"],
    *["0000-12-15 04:45:51", "0000-04-30", "2024-5-6 07:08:09", "2024-02-30 07:08:09 Z", "2024-05-06 07:08:09\n"],
    *["2024-05-06\t07:08:09", "2024-04-31", "2023-02-29", "1900-02-29", "2024-13-01", "2024-00-10", "2024-01-00"],
    *["infinity", "now", "today", "epoch", "2024-05-06 BC", "10000-01-01", "2024-05-06 07:60", "2024-05-06 07:08:60"],
    *["9999-12-31 23:59:59 -08:00", "0001-01-01 00:00:00 +01:00", "03/04/2024"],
]
MOMENT_TEXT = [
    NULL,
    *[read_as(value, micros(*when)) for value, when in MOMENTS],
    *[read_as(value, f"?{value}") for value in UNREADABLE_MOMENTS],
]
PADDED_MOMENT_TEXT = [
    *[read_as(value, micros(*when)) for value, when in MOMENTS],
    *[read_as(value, f"?{value.ljust(45)}") for value in UNREADABLE_MOMENTS],
]
ZONED_TEXT = [
    NULL,
    read_as("2026-03-08 06:59:59 Z", micros(2026, 3, 8, 1, 59, 59)),
    read_as("2026-03-08 07:30:00 Z", micros(2026, 3, 8, 3, 30)),
    read_as("2026-03-08 02:30:00", micros(2026, 3, 8, 2, 30)),
    read_as("2026-11-01 01:30:00 -05:00", micros(2026, 11, 1, 1, 30)),
    read_as("9999-12-31 23:59:59 Z", micros(9999, 12, 31, 18, 59, 59)),
    read_as("N/A", "?N/A"),
]
NEEDS_OFFSET_TEXT = [
    NULL,
    read_as("2024-05-06 07:08:00 +00:00", micros(2024, 5, 6, 7, 8)),
    *[read_as(v, f"?{v}") for v in ("2024-05-06 07:08:00", "2024-05-06T07:08", "2024-05-06", "")],
]
TIMES_OF_DAY = [
    ("00:00", 0),
    ("07:08", 25_680_000_000),
    ("07:08:09", 25_689_000_000),
    ("  07:08:09.5  ", 25_689_500_000),
    ("07:08:09.1234571", 25_689_123_457),
    ("23:59:59.9999999", 86_399_999_999),
]
UNREADABLE_TIMES = [
    *["", " ", "N/A", "07", "7:08", "07:8", "07:08:9", "24:00", "24:00:00", "25:00", "07:60", "07:08:60"],
    *["07:08:09.", "07:08:09.12345678", "07:08:09:123", "07:08 PM", "07:08:09Z", "07:08:09 -08:00", "07:08 +05:30"],
    *["07:08:09 UTC", "1970-01-01 07:08", "T07:08", "07.08", "07:08\n", "allballs"],
]
TIME_TEXT = [
    NULL,
    *[read_as(value, str(result)) for value, result in TIMES_OF_DAY],
    *[read_as(value, f"?{value}") for value in UNREADABLE_TIMES],
]


def decimals(precision: int, scale: int) -> list[Value]:
    unit = Decimal(1).scaleb(-scale)
    largest = Decimal((0, (9,) * precision, -scale))  # built exactly: arithmetic would round to 28 digits
    values = [Decimal(0), unit, -unit, largest, largest.copy_negate()]
    return [NULL, *[number(f"{value:f}") for value in values]]


def integers(*values: int) -> list[Value]:
    return [NULL, *[integer(value) for value in values]]


def padded(width: int, *values: str) -> list[Value]:
    return [NULL, *[(text(value)[0], value.ljust(width)) for value in values]]


def numeric_case(precision: int, scale: int):
    return f"numeric({precision},{scale})", decimals(precision, scale), How(Family.NUMBER, scale=scale)


NOT_NUMBERS = [odd("NaN", "?NaN")]
# numeric without a precision holds any size. 1e32 is the first too large for decimal(38,6).
ANY_NUMBER = [
    NULL,
    *[number(v) for v in ("0", "-0.0000001", "0.0000005", "-0.0000005", "12.5", NINES, f"{NINES}.9999994")],
    *[odd(v, f"?{v}") for v in (f"{NINES}.9999995", "-1" + "0" * 32)],
    *NOT_NUMBERS,
]
CHARS = ("", "a", "a  ", " a", "abc", "\u00e9\U0001f600")
NEW_YORK = How(Family.TIMESTAMP, time_zone="America/New_York")

CASES: dict[str, tuple[str, list[Value], How]] = {
    **{f"numeric({p},{s})": numeric_case(p, s) for p, s in [(9, 0), (18, 2), (20, 7), (38, 6), (38, 10), (38, 18)]},
    "numeric(38,0)": numeric_case(38, 0),
    "numeric at a larger scale": ("numeric(18,2)", decimals(18, 2), How(Family.NUMBER, scale=9)),
    "numeric with NaN": ("numeric(9,2)", [NULL, number("1.50"), *NOT_NUMBERS], How(Family.NUMBER, scale=2)),
    "numeric without precision": ("numeric", ANY_NUMBER, How(Family.NUMBER, scale=6)),
    "domain": ("{schema}.price", decimals(12, 2), How(Family.NUMBER, scale=2)),
    "smallint": ("smallint", integers(-32768, 32767), How(Family.NUMBER)),
    "integer": ("integer", integers(-(2**31), 2**31 - 1, 0), How(Family.NUMBER)),
    "bigint": ("bigint", integers(-(2**63), -1, 0, 2**63 - 1), How(Family.NUMBER)),
    "integer with decimals": ("integer", integers(-(2**31), 0, 7), How(Family.NUMBER, scale=2)),
    "money": (
        "money",
        [NULL, *[number(v) for v in ("92233720368547758.07", "-92233720368547758.08", "0.01", "-0.01", "0")]],
        How(Family.NUMBER, scale=2),
    ),
    "boolean as number": ("boolean", [NULL, ("true", True), ("false", False)], How(Family.NUMBER, scale=2)),
    "double as number 6": ("double precision", MEASURES, How(Family.NUMBER, scale=6)),
    "double as number 10": ("double precision", ANY_SCALE, How(Family.NUMBER, scale=10)),
    "double as number 0": ("double precision", ANY_SCALE, How(Family.NUMBER)),
    "real as number": ("real", SINGLES, How(Family.NUMBER, scale=6)),
    "text as number": (
        "text",
        [*UNCONVERTIBLE, *NUMERIC_TEXT, *EXPONENT_TEXT, *LIMIT_TEXT],
        How(Family.NUMBER, scale=6),
    ),
    "text as number above 6": (
        "character varying(20)",
        [NULL, text("N/A"), text("0.00000001"), text("-3"), text("")],
        How(Family.NUMBER, scale=8),
    ),
    "text as number 0": ("text", [NULL, text("N/A"), text("2.5"), text("-2.5"), text("-0.4")], How(Family.NUMBER)),
    "char as number": (
        "character(6)",
        [NULL, (text("12")[0], "12    "), (text("x")[0], "x     ")],
        How(Family.NUMBER, scale=2),
    ),
    "boolean": ("boolean", [NULL, ("true", True), ("false", False)], How(Family.BOOLEAN)),
    "text as boolean": ("character varying(10)", BOOLEAN_TEXT, How(Family.BOOLEAN)),
    "date": ("date", DATES, How(Family.DATE)),
    "odd dates": ("date", [*INFINITE, odd("0044-03-15 BC", str(BEFORE_YEAR_ONE))], How(Family.DATE)),
    "date as timestamp": ("date", DATES, How(Family.TIMESTAMP)),
    "odd dates as timestamp": (
        "date",
        [*INFINITE, odd("300000-01-02", "?300000-01-02")],
        How(Family.TIMESTAMP),
    ),
    "timestamp": ("timestamp without time zone", [*CLOCKS, *INFINITE], How(Family.TIMESTAMP)),
    "timestamp in a zone": ("timestamp", CLOCKS, NEW_YORK),
    "timestamp(0)": ("timestamp(0)", [NULL, moment("2026-03-08T02:30:00")], How(Family.TIMESTAMP)),
    "timestamptz": ("timestamp with time zone", [*INSTANTS, *EDGE_INSTANTS, *INFINITE], How(Family.TIMESTAMP)),
    "timestamptz in New York": ("timestamptz", INSTANTS, NEW_YORK),
    "timestamptz in Kolkata": ("timestamptz", INSTANTS, How(Family.TIMESTAMP, time_zone="Asia/Kolkata")),
    "text as timestamp": ("text", MOMENT_TEXT, How(Family.TIMESTAMP)),
    "char as timestamp": ("character(45)", PADDED_MOMENT_TEXT, How(Family.TIMESTAMP)),
    "text as timestamp in a zone": ("text", ZONED_TEXT, NEW_YORK),
    "text that needs an offset": ("text", NEEDS_OFFSET_TEXT, How(Family.TIMESTAMP, needs_offset=True)),
    "time": ("time without time zone", TIMES, How(Family.TIME)),
    "time 24:00": ("time", [NULL, odd("24:00", "?24:00:00")], How(Family.TIME)),
    "time(0)": ("time(0)", [NULL, clock("23:59:59")], How(Family.TIME)),
    "timestamp as time": ("timestamp", CLOCKS, How(Family.TIME)),
    "infinite timestamp as time": ("timestamp", INFINITE, How(Family.TIME)),
    "timestamptz as time": ("timestamptz", [*INSTANTS, *EDGE_INSTANTS], How(Family.TIME)),
    "text as time": ("text", TIME_TEXT, How(Family.TIME)),
    "text": ("text", STRINGS, How(Family.TEXT)),
    "varchar": ("character varying(20)", [NULL, text(""), text("caf\u00e9 "), text("it's")], How(Family.TEXT)),
    "varchar trimmed": (
        "character varying(20)",
        [NULL, text(""), text("  "), text("a  "), text("tab\t "), text("nbsp\u00a0 ")],
        How(Family.TEXT, trim=True),
    ),
    "char": ("character(5)", padded(5, *CHARS), How(Family.TEXT)),
    "char trimmed": ("character(5)", padded(5, *CHARS), How(Family.TEXT, trim=True)),
    "json": ("json", [NULL, text('{"a":  1, "b": "\u00e9\\n"}'), text("[]")], How(Family.TEXT)),
    "jsonb": ("jsonb", [NULL, text('{"a": 1}'), text("[]")], How(Family.TEXT)),
    "xml": ("xml", [NULL, text('<a b="1">text \u00e9</a>')], How(Family.TEXT)),
    "enum": ("{schema}.mood", [NULL, text("sad"), text("Happy and \u00e9")], How(Family.TEXT)),
    "name": ("name", [NULL, text("pg_class"), text("\u00e9")], How(Family.TEXT)),
    "inet": ("inet", [NULL, text("10.0.0.1"), text("10.0.0.0/8"), text("::1")], How(Family.TEXT)),
    "cidr": ("cidr", [NULL, text("10.0.0.0/8"), text("192.168.0.1/32")], How(Family.TEXT)),
    "macaddr": ("macaddr", [NULL, text("08:00:2b:01:02:03")], How(Family.TEXT)),
    "uuid": ("uuid", GUIDS, How(Family.GUID)),
    "text as guid": ("text", GUID_TEXT, How(Family.GUID)),
    "bytea": ("bytea", BINARIES, How(Family.BINARY)),
    "double": ("double precision", DOUBLES, How(Family.FLOAT)),
    "real": ("real", [*SINGLES, *ODD_SINGLES], How(Family.FLOAT)),
    "text as float": ("text", FLOAT_TEXT, How(Family.FLOAT)),
    "double to six digits": ("double precision", six_digit_doubles(), SIX),
    "real to six digits": ("real", six_digit_singles(), SIX),
    "text to six digits": ("text", SIX_DIGIT_TEXT, SIX),
}


@pytest.fixture(scope="module")
def cases(postgres, schema):
    """One table for each case."""
    return {name: stored_table(postgres, schema, kind, values) for name, (kind, values, _) in CASES.items()}


@pytest.mark.parametrize("case", CASES)
def test_text_matches_reference(postgres, cases, case):
    _, values, how = CASES[case]
    relation, column = cases[case]
    assert column.type.family is not Family.OTHER
    assert texts(postgres, relation, column, len(values), how) == expected(values, how)


@pytest.mark.parametrize("case", CASES)
def test_typed_values_can_be_aggregated(postgres, cases, case):
    """Nothing raises in an aggregate either, and only values that have no form are left out."""
    _, values, how = CASES[case]
    relation, column = cases[case]
    [(count,)] = postgres.rows(f"SELECT COUNT({DIALECT.typed(Field(column, how))}) FROM {table_name(relation)}")
    converted = [value for value in expected(values, how) if value is not None]
    if how.family not in (Family.TEXT, Family.GUID):
        converted = [value for value in converted if not value.startswith("?")]
    assert count == len(converted)


def test_every_type_is_read_as_meant(postgres, schema):
    kinds = {
        "smallint": Family.NUMBER,
        "numeric(10,2)": Family.NUMBER,
        "numeric": Family.NUMBER,
        "money": Family.NUMBER,
        "real": Family.FLOAT,
        "double precision": Family.FLOAT,
        "boolean": Family.BOOLEAN,
        "date": Family.DATE,
        "timestamp(3)": Family.TIMESTAMP,
        "timestamptz": Family.TIMESTAMP,
        "time(2)": Family.TIME,
        "timetz": Family.OTHER,
        "character(3)": Family.TEXT,
        "bpchar": Family.TEXT,
        "varchar": Family.TEXT,
        "text": Family.TEXT,
        "json": Family.TEXT,
        "macaddr8": Family.OTHER,
        "uuid": Family.GUID,
        "bytea": Family.BINARY,
        "integer[]": Family.OTHER,
        "numeric(5,1)[]": Family.OTHER,
        "int4range": Family.OTHER,
        "interval": Family.OTHER,
        "bit(3)": Family.OTHER,
        "point": Family.OTHER,
        '"char"': Family.OTHER,
        "oid": Family.OTHER,
        "{schema}.mood": Family.TEXT,
        "{schema}.price": Family.NUMBER,
    }
    relation = make_table(postgres, schema, {f"c{index}": kind for index, kind in enumerate(kinds)}, [])
    found = types_of(postgres, table_name(relation))
    assert [column.type.family for column in found] == list(kinds.values())
    for column in found:
        if column.type.family is not Family.OTHER:
            how = choose(column.type, column.type)
            assert isinstance(how, How), column.type.native
            assert postgres.rows(text_query_without_id(relation, column, how)) == []


def text_query_without_id(relation: Relation, column: Column, how: How) -> str:
    return f"SELECT {DIALECT.text(Field(column, how))} AS t FROM {table_name(relation)}"


@pytest.mark.parametrize(
    "rows",
    [[(None, "c"), ("\x1e", "c")], [("a\x1fb", "c"), ("a", "b\x1fc")]],
    ids=["null marker as text", "separator inside text"],
)
def test_text_cannot_imitate_a_null_or_a_column_boundary(postgres, schema, rows):
    values = [tuple(NULL if value is None else text(value) for value in row) for row in rows]
    relation = make_table(postgres, schema, {"a": "text", "b": "text"}, values)
    fields = [Field(column, How(Family.TEXT)) for column in types_of(postgres, table_name(relation))]
    found = [row_hash for _, row_hash, _ in postgres.rows(DIALECT.hashes_query(relation, [], fields, 1, [0]))]
    assert len(set(found)) == 2
    assert sorted(found) == sorted(reference.row_hash(row, [How(Family.TEXT)] * 2, "utf-8") for row in rows)


@pytest.mark.parametrize("count", [1, 99, 100, 198, 199, 300, 1600])
def test_wide_rows(postgres, schema, count):
    row = tuple(NULL if i % 7 == 0 else text(f"v{i}") for i in range(count))
    relation = make_table(postgres, schema, {f"c{i}": "text" for i in range(count)}, [row])
    fields = [Field(column, How(Family.TEXT)) for column in types_of(postgres, table_name(relation))]
    stored = [value for _, value in row]
    hows = [How(Family.TEXT)] * count
    row_hash = reference.row_hash(stored, hows, "utf-8")
    key_hash = reference.row_hash(stored[1:2], hows[1:2], "utf-8") if count > 1 else row_hash
    query = DIALECT.hashes_query(relation, fields[1:2], fields, 1, [0])
    assert postgres.rows(query) == [(key_hash, row_hash, 1)]


NAMES = ["a]b", "a`b", "a'b", 'a"b', "a\\b", "a b.c", "select", "%s"]
NAMES += ["Capital", "capital", "\u00fcn\u00efc\u00f8d\u00e9"]
# What the queries call their own columns and tables.
NAMES += ["h", "v", "q", "b", "kh", "rh", "c0", "bucket", "part", "row_count", "in_window", "dqparity0"]
NAMES += ["dqparity_hash", "m0"]


@pytest.mark.parametrize("keys", [0, 1])
def test_hostile_names(postgres, schema, keys):
    odd_schema = f'{schema} O\'d "d" \\ \u00e9'
    table = 'My "Table" \\ it\'s \u00e9.x'
    postgres.execute(f"CREATE SCHEMA {DIALECT.quote(odd_schema)}")
    try:
        name = f"{DIALECT.quote(odd_schema)}.{DIALECT.quote(table)}"
        definitions = ", ".join(f"{DIALECT.quote(column)} text" for column in NAMES)
        postgres.execute(f"CREATE TABLE {name} ({definitions})")
        postgres.execute(f"INSERT INTO {name} VALUES ({', '.join(text(column)[0] for column in NAMES)})")
        relation = Relation(table=(odd_schema, table), filter='h = \'h\' AND "a""b" = \'a"b\' -- note')
        fields = [Field(column, How(Family.TEXT)) for column in types_of(postgres, name)]
        hows = [How(Family.TEXT)] * len(NAMES)
        row_hash = reference.row_hash(NAMES, hows, "utf-8")
        key_hash = reference.row_hash(NAMES[:1], hows[:1], "utf-8") if keys else row_hash
        window = "kh = 'kh' AND dqparity0 = 'dqparity0' -- window"

        buckets = DIALECT.buckets_query(relation, fields[:keys], fields, 1, window)
        hashes = DIALECT.hashes_query(relation, fields[:keys], fields, 1, [0], window)
        values = DIALECT.values_query(relation, fields[:keys], fields, [key_hash])

        assert [tuple(row[:2]) for row in postgres.rows(buckets)] == [(0, 1)]
        assert postgres.rows(hashes) == [(key_hash, row_hash, 1)]
        assert postgres.rows(values) == [(key_hash, *NAMES)]
    finally:
        postgres.execute(f"DROP SCHEMA {DIALECT.quote(odd_schema)} CASCADE")


LITERALS = ["a]b", "it's", 'a"b', "a\\b", "\\", "'", "a''b", "x\\' OR 1=1 --", "\U0001f600", "line\nbreak"]


@pytest.mark.parametrize(
    ("kind", "stored", "cutoff"),
    [
        ("timestamp", [moment("2026-03-08T07:29:59"), moment("2026-03-08T07:30:00")], datetime(2026, 3, 8, 7, 30)),
        (
            "timestamptz",
            [moment("2026-03-08T12:59:59+05:30"), moment("2026-03-08T13:00:00+05:30")],
            datetime(2026, 3, 8, 7, 30, tzinfo=UTC),
        ),
        ("date", [day("2026-03-07"), day("2026-03-08")], date(2026, 3, 8)),
        ("numeric(18,2)", [number("99.99"), number("100.00")], Decimal(100)),
        ("text", [text("2026-03-08 07:29:59.999"), text("2026-03-08T07:30:00")], datetime(2026, 3, 8, 7, 30)),
        (
            "character varying(40)",
            [text("2026-03-08 12:59:59+05:30"), text("2026-03-08 07:30:00Z")],
            datetime(2026, 3, 8, 7, 30, tzinfo=UTC),
        ),
    ],
)
def test_cutoff_conditions(postgres, schema, kind, stored, cutoff):
    relation = make_table(postgres, schema, {"v": kind}, [(stored[0],), (stored[1],), (NULL,)])
    [column] = types_of(postgres, table_name(relation))
    count = f"SELECT COUNT(*) FROM {table_name(relation)} WHERE "
    assert postgres.rows(count + DIALECT.before(column, cutoff)) == [(2,)]  # the earlier one and NULL
    assert postgres.rows(count + DIALECT.since(column, cutoff)) == [(1,)]


COLUMNS = {
    "id": ("bigint", "BIGINT", How(Family.NUMBER)),
    "amount": ("numeric(18,2)", "DECIMAL(18,2)", How(Family.NUMBER, scale=2)),
    "ratio": ("double precision", "DOUBLE", How(Family.FLOAT)),
    "name": ("text", "STRING", How(Family.TEXT)),
    "born": ("date", "DATE", How(Family.DATE)),
    "seen": ("timestamp", "TIMESTAMP_NTZ", How(Family.TIMESTAMP)),
    "at": ("timestamptz", "TIMESTAMP", How(Family.TIMESTAMP)),
    "flag": ("boolean", "BOOLEAN", How(Family.BOOLEAN)),
    "blob": ("bytea", "BINARY", How(Family.BINARY)),
    "uid": ("uuid", "STRING", How(Family.GUID)),
    "clock": ("time", "STRING", How(Family.TIME)),
    "written": ("text", "STRING", How(Family.NUMBER, scale=6)),
    "measured": ("double precision", "DOUBLE", How(Family.NUMBER, scale=6)),
}
HOWS = [how for _, _, how in COLUMNS.values()]
BUCKETS = 7


def random_row(index: int) -> tuple[Value, ...]:
    def maybe(value: Value) -> Value:
        return NULL if RANDOM.random() < 0.1 else value

    born = date(2000, 1, 1) + timedelta(days=RANDOM.randint(-20000, 20000))
    seen = datetime(2026, 1, 1) + timedelta(microseconds=RANDOM.randint(-(10**15), 10**15))
    at = (datetime(2026, 1, 1) + timedelta(microseconds=RANDOM.randint(-(10**15), 10**15))).replace(tzinfo=UTC)
    flag = RANDOM.random() < 0.5
    uid = str(uuid.UUID(int=RANDOM.getrandbits(128)))
    of_day = (datetime(2026, 1, 1) + timedelta(microseconds=RANDOM.randrange(86_400_000_000))).time()
    written = RANDOM.choice(["12.5", "-7", "N/A", "", " 3 ", f"{RANDOM.randint(-(10**9), 10**9)}.25"])
    return (
        integer(index),
        maybe(number(f"{Decimal(RANDOM.randint(-(10**9), 10**9)).scaleb(-2):f}")),
        maybe(real(RANDOM.uniform(-1e6, 1e6))),
        maybe(text("".join(RANDOM.choice("abc \u00e9\U0001f600'\\\"\n\t") for _ in range(RANDOM.randint(0, 12))))),
        maybe(day(born.isoformat())),
        maybe(moment(seen.isoformat())),
        maybe(moment(at.isoformat())),
        maybe((str(flag).lower(), flag)),
        maybe(binary(RANDOM.randbytes(RANDOM.randint(0, 8)))),
        maybe((f"'{uid}'", uid)),
        maybe((f"'{of_day.isoformat()}'", of_day)),
        maybe(text(written)),
        maybe(real(RANDOM.uniform(-1e9, 1e9))),
    )


ROWS = [random_row(index) for index in range(400)]
STORED = [[value for _, value in row] for row in ROWS]


@pytest.fixture(scope="module")
def table(postgres, schema):
    return make_table(postgres, schema, {name: kind for name, (kind, _, _) in COLUMNS.items()}, ROWS)


@pytest.fixture(scope="module")
def fields(postgres, table):
    columns = types_of(postgres, table_name(table))
    return [Field(column, how) for column, how in zip(columns, HOWS, strict=True)]


def hashed(rows: list[list], keys: int) -> list[tuple[str, str]]:
    """(key_hash, row_hash) when the first `keys` columns are the key. 0 means the whole row."""
    result = []
    for row in rows:
        row_hash = reference.row_hash(row, HOWS, "utf-8")
        result.append((reference.row_hash(row[:keys], HOWS[:keys], "utf-8") if keys else row_hash, row_hash))
    return result


def totals_wanted(fields: list[Field]) -> list[Metric]:
    by_name = {f.column.name: f for f in fields}
    numbers = ("id", "amount", "ratio", "written", "measured")
    wanted = [(kind, name) for name in numbers for kind in ("sum", "min", "max", "nulls")]
    wanted += [("sum", "flag"), ("nulls", "flag"), ("nulls", "uid")]
    wanted += [(kind, name) for name in ("born", "seen", "at", "clock") for kind in ("min", "max", "nulls")]
    wanted += [(kind, name) for name in ("name", "blob") for kind in ("length", "nulls")]
    return [Metric("rows"), *[Metric(kind, by_name[name]) for kind, name in wanted]]


def test_totals_query(postgres, table, fields):
    metrics = totals_wanted(fields)
    [found] = postgres.rows(DIALECT.totals_query(table, metrics))

    for metric, raw in zip(metrics, found, strict=True):
        value = normalise(raw, metric)
        if metric.field is None:
            assert value == len(ROWS)
            continue
        name, how = metric.field.column.name, metric.field.how
        index = list(COLUMNS).index(name)
        stored = [row[index] for row in STORED if row[index] is not None]
        if metric.kind == "nulls":
            assert value == len(ROWS) - len(stored), name
            continue
        if metric.kind == "length":
            assert value == sum(len(v.encode()) if name == "name" else len(v) for v in stored), name
            continue
        aggregate = {"sum": sum, "min": min, "max": max}[metric.kind]
        if how.family is Family.FLOAT:
            assert value == pytest.approx(aggregate(stored), rel=1e-9)
            continue
        converted = [reference.comparison_text(v, how) for v in stored]
        kind = Decimal if how.family is Family.NUMBER else int
        assert value == aggregate([kind(v) for v in converted if not v.startswith("?")]), (metric.kind, name)


@pytest.mark.parametrize("values", [[math.nan, 1.0], [math.inf, 1.0], [-math.inf], [None], [0.1, 0.2]])
def test_float_totals_keep_what_floats_can_be(postgres, schema, values):
    relation = make_table(postgres, schema, {"v": "double precision"}, [(real(v) if v else NULL,) for v in values])
    [column] = types_of(postgres, table_name(relation))
    metrics = [Metric(kind, Field(column, How(Family.FLOAT))) for kind in ("sum", "max")]
    [found] = postgres.rows(DIALECT.totals_query(relation, metrics))
    stored = [v for v in values if v is not None]
    for metric, raw in zip(metrics, found, strict=True):
        value = normalise(raw, metric)
        if not stored:
            assert value is None
        elif any(math.isnan(v) for v in stored):
            assert math.isnan(value)
        else:
            assert value == (sum(stored) if metric.kind == "sum" else max(stored))


@pytest.mark.parametrize("keys", [0, 1, 2])
def test_buckets_query(postgres, table, fields, keys):
    query = DIALECT.buckets_query(table, fields[:keys], fields, BUCKETS)
    found = {bucket: (rows, int(total)) for bucket, rows, total in postgres.rows(query)}
    assert found == reference.bucket_rows(hashed(STORED, keys), BUCKETS)


def test_queries_survive_comments_and_work_as_derived_tables(postgres, table, fields):
    source = table_name(table)
    relation = Relation(query=f"SELECT * FROM {source} -- all of it", filter="id < 300 -- some of it")
    query = DIALECT.buckets_query(relation, fields[:1], fields, BUCKETS, where="id >= 100 -- and this")
    found = {bucket: (rows, int(total)) for bucket, rows, total in postgres.rows(query)}
    assert found == reference.bucket_rows(hashed(STORED[100:300], 1), BUCKETS)
    assert len(postgres.rows(f"SELECT * FROM ({query}) AS q")) == len(found)
    for keys in (0, 1):
        hashes = DIALECT.hashes_query(relation, fields[:keys], fields, 1, [0], in_window="id < 200 -- early ones")
        assert postgres.rows(f"SELECT SUM(in_window) FROM ({hashes}) AS q") == [(200,)]
    totals = DIALECT.totals_query(relation, [Metric("rows")])
    assert postgres.rows(f"SELECT * FROM ({totals}) AS q") == [(300,)]


@pytest.mark.parametrize("keys", [0, 1])
def test_hashes_query(postgres, table, fields, keys):
    chosen = [1, 4]
    window = DIALECT.before(fields[0].column, Decimal(200))
    query = DIALECT.hashes_query(table, fields[:keys], fields, BUCKETS, chosen, in_window=window)
    assert sorted(postgres.rows(query)) == sorted(
        (key_hash, row_hash, int(index < 200))
        for index, (key_hash, row_hash) in enumerate(hashed(STORED, keys))
        if reference.bucket(key_hash, BUCKETS) in chosen
    )


@pytest.mark.parametrize("keys", [0, 1])
def test_values_query(postgres, table, fields, keys):
    picked = [3, 77, 250]
    key_hashes = [hashed(STORED, keys)[index][0] for index in picked]
    query = DIALECT.values_query(table, fields[:keys], fields, [key_hashes[0].upper(), *key_hashes[1:]])
    found = {key_hash: values for key_hash, *values in postgres.rows(query)}
    assert found == {
        key_hash: [reference.comparison_text(v, how) for v, how in zip(STORED[index], HOWS, strict=True)]
        for index, key_hash in zip(picked, key_hashes, strict=True)
    }


def test_thousands_of_buckets_and_hashes_can_be_chosen(postgres, schema):
    relation = make_table(postgres, schema, {"id": "bigint"}, [(integer(number),) for number in range(50)])
    fields = [Field(column, How(Family.NUMBER)) for column in types_of(postgres, table_name(relation))]
    stored = [reference.row_hash([number], [How(Family.NUMBER)], "utf-8") for number in range(50)]
    every_bucket = DIALECT.hashes_query(relation, fields, fields, 65536, range(65536))
    assert sorted(row_hash for _, row_hash, _ in postgres.rows(every_bucket)) == sorted(stored)
    others = [reference.sha256(f"other {number}", "utf-8") for number in range(4998)]
    wanted = DIALECT.values_query(relation, fields, fields, [*others, stored[3], stored[7]])
    assert sorted(value for _, value in postgres.rows(wanted)) == ["3", "7"]


@pytest.mark.parametrize("case", ["enum", "json", "jsonb", "xml", "inet", "char", "name"])
def test_text_types_have_a_length(postgres, cases, case):
    _, values, how = CASES[case]
    relation, column = cases[case]
    metric = Metric("length", Field(column, how))
    [(length,)] = postgres.rows(DIALECT.totals_query(relation, [metric]))
    assert length == sum(len(value.encode()) for value in expected(values, how) if value is not None)


# Settings that change how PostgreSQL reads or writes values. A pipeline's sessions can't be configured.
SETTINGS = [
    {"datestyle": "ISO, MDY", "timezone": "UTC", "extra_float_digits": "1"},
    {
        "datestyle": "SQL, DMY",
        "intervalstyle": "sql_standard",
        "timezone": "America/New_York",
        "extra_float_digits": "-15",
        "bytea_output": "escape",
        "standard_conforming_strings": "off",
        "search_path": "pg_catalog",
    },
    {
        "datestyle": "German",
        "intervalstyle": "iso_8601",
        "timezone": "Asia/Kolkata",
        "extra_float_digits": "0",
        "lc_numeric": "de_DE.UTF-8",
        "search_path": "",
    },
    {"datestyle": "Postgres, YMD", "timezone": "Pacific/Chatham", "extra_float_digits": "3"},
]


def representative_answers(server, cases, table, fields, cut_offs) -> dict[str, list]:
    """Every family, buckets, hashes, values, totals and the cut-off."""
    queries = {name: text_query(*cases[name], CASES[name][2]) for name in CASES}
    wanted = [key_hash for key_hash, _ in hashed(STORED, 1)[::40]]
    for keys in (0, 1):
        queries[f"buckets {keys}"] = DIALECT.buckets_query(table, fields[:keys], fields, BUCKETS)
        queries[f"hashes {keys}"] = DIALECT.hashes_query(table, fields[:keys], fields, BUCKETS, [0, 3])
    queries["values"] = DIALECT.values_query(table, fields[:1], fields, wanted)
    queries["totals"] = DIALECT.totals_query(table, totals_wanted(fields))
    for name, (relation, column, cutoff) in cut_offs.items():
        source = f"SELECT COUNT(*) FROM {table_name(relation)} WHERE "
        queries[f"before {name}"] = source + DIALECT.before(column, cutoff)
        queries[f"since {name}"] = source + DIALECT.since(column, cutoff)
    queries["literals"] = f"SELECT {', '.join(f'{DIALECT.literal(v)} AS c{i}' for i, v in enumerate(LITERALS))}"
    return {name: sorted(server.rows(f"SELECT * FROM ({query}) AS q"), key=str) for name, query in queries.items()}


def test_session_settings_change_no_answer(postgres, schema, cases, table, fields):
    cut_offs = {}
    for name, kind, cutoff in [
        ("timestamp", "timestamp", datetime(2026, 3, 8, 7, 30)),
        ("timestamptz", "timestamptz", datetime(2026, 3, 8, 7, 30, tzinfo=UTC)),
        ("date", "date", date(2026, 3, 8)),
        ("number", "numeric(18,2)", Decimal("20260308.5")),
    ]:
        value = {"number": "20260308", "date": "2026-03-07"}.get(name, "2026-03-08 07:29:59+00")
        relation = make_table(postgres, schema, {"v": kind}, [((f"'{value}'", None),), (NULL,)])
        cut_offs[name] = (relation, types_of(postgres, table_name(relation))[0], cutoff)

    answers = []
    for settings in SETTINGS:
        try:
            for name, value in settings.items():
                try:
                    postgres.execute(f"SET {name} = '{value}'")
                except Exception:
                    # A locale the server's machine may not have, and a setting that PostgreSQL 19 took away.
                    if name not in ("lc_numeric", "standard_conforming_strings"):
                        raise
            answers.append(representative_answers(postgres, cases, table, fields, cut_offs))
        finally:
            postgres.execute("RESET ALL")
    for settings, found in zip(SETTINGS[1:], answers[1:], strict=True):
        different = [name for name in found if found[name] != answers[0][name]]
        assert different == [], settings
    assert answers[0]["literals"] == [tuple(LITERALS)]
    assert answers[0]["before date"] == [(2,)]


SPARK = SparkSql().using("utf-8")


@pytest.fixture(scope="module")
def view(request):
    spark = request.getfixturevalue("spark")

    def constant(value: object, kind: str) -> str:
        if value is None:
            return f"CAST(NULL AS {kind})"
        if isinstance(value, str):
            return f"CAST(X'{value.encode().hex()}' AS STRING)"
        if isinstance(value, bytes):
            return f"X'{value.hex()}'"
        if isinstance(value, datetime):
            suffix = "" if value.tzinfo is None else "Z"
            return f"{kind}'{value.replace(tzinfo=None).isoformat()}{suffix}'"
        if isinstance(value, time):
            return f"'{value.isoformat()}'"
        return f"CAST('{value}' AS {kind})"

    kinds = [kind for _, kind, _ in COLUMNS.values()]
    values = ", ".join(
        "(" + ", ".join(constant(value, kind) for value, kind in zip(row, kinds, strict=True)) + ")" for row in STORED
    )
    name = f"dqparity_{uuid.uuid4().hex}"
    selects = ", ".join(SPARK.quote(column) for column in COLUMNS)
    spark.sql(f"SELECT * FROM VALUES {values} AS t({selects})").createOrReplaceTempView(name)
    found = [Field(Column(column, SPARK.parse_type(kind.lower())), how) for column, (_, kind, how) in COLUMNS.items()]
    yield spark, Relation(table=(name,)), found
    spark.catalog.dropTempView(name)


def spark_rows(spark, sql: str) -> list[tuple]:
    return [tuple(row) for row in spark.sql(sql).collect()]


@pytest.mark.parametrize("keys", [0, 1, 2])
def test_spark_gives_the_same(postgres, table, fields, view, keys):
    spark, relation, others = view
    ours = postgres.rows(DIALECT.buckets_query(table, fields[:keys], fields, BUCKETS))
    theirs = spark_rows(spark, SPARK.buckets_query(relation, others[:keys], others, BUCKETS))
    assert sorted((b, n, int(total)) for b, n, total in ours) == sorted((b, n, int(total)) for b, n, total in theirs)

    ours = postgres.rows(DIALECT.hashes_query(table, fields[:keys], fields, BUCKETS, [0, 2, 5]))
    theirs = spark_rows(spark, SPARK.hashes_query(relation, others[:keys], others, BUCKETS, [0, 2, 5]))
    assert sorted(ours) == sorted(theirs)

    wanted = [key_hash for key_hash, _ in hashed(STORED, keys)[::17]]
    ours = postgres.rows(DIALECT.values_query(table, fields[:keys], fields, wanted))
    theirs = spark_rows(spark, SPARK.values_query(relation, others[:keys], others, wanted))
    assert sorted(ours, key=str) == sorted(theirs, key=str)
    assert len(ours) == len(wanted)


def test_spark_gives_the_same_totals(postgres, table, fields, view):
    spark, relation, others = view
    ours_metrics, theirs_metrics = totals_wanted(fields), totals_wanted(others)
    [ours] = postgres.rows(DIALECT.totals_query(table, ours_metrics))
    [theirs] = spark_rows(spark, SPARK.totals_query(relation, theirs_metrics))
    for metric, mine, other in zip(ours_metrics, ours, theirs, strict=True):
        mine, other = normalise(mine, metric), normalise(other, metric)
        if metric.field is not None and metric.field.how.family is Family.FLOAT:
            assert mine == pytest.approx(other, rel=1e-9)
        else:
            assert mine == other, (metric.kind, metric.field and metric.field.column.name)
