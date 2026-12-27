"""MySQL and MariaDB have to give the same text and hashes as the plain Python reference.

Tables are named lpmy_<random> and dropped at the end.
"""

from __future__ import annotations

import math
import random
import re
import struct
import uuid
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
from decimal import Decimal

import pytest
import reference

from dqparity.dialects.mysql import MySql
from dqparity.model import Column, Family, Field, How, Metric, Relation

pymysql = pytest.importorskip("pymysql")

pytestmark = pytest.mark.live

DIALECT = MySql()
ENCODINGS = ("utf-8", "utf-16le")
RANDOM = random.Random(20261226)


@dataclass(frozen=True)
class Failed:
    """A stored value that has no converted form, as the text the server shows for it."""

    stored: str


# A value is a pair: the SQL constant that stores it, and what Python says is stored.
Value = tuple[str, object]
NULL: Value = ("NULL", None)


def text(value: str) -> Value:
    """Given as UTF-8 bytes, so that no escaping can change it."""
    return f"_utf8mb4 X'{value.encode().hex()}'", value


def integer(value: int) -> Value:
    return str(value), value


def number(value: str) -> Value:
    return f"'{value}'", Decimal(value)


def real(value: float) -> Value:
    written = repr(value)
    return written if "e" in written else f"{written}e0", value


def six(value: float) -> float:
    return float(f"{value:.5e}")


def single(value: float, shown: str = ".5e") -> Value:
    """For a FLOAT column. The stored value is what every client gets: 6 digits, or those of a FLOAT(M,D)."""
    stored = struct.unpack("f", struct.pack("f", value))[0]
    return real(stored)[0], float(format(stored, shown))


def day(value: str) -> Value:
    return f"'{value}'", date.fromisoformat(value)


def moment(value: str) -> Value:
    return f"'{value}'", datetime.fromisoformat(value)


def instant(value: str) -> Value:
    """For a TIMESTAMP column, written while the session is in UTC."""
    return f"'{value}'", datetime.fromisoformat(value).replace(tzinfo=UTC)


def clock(value: str) -> Value:
    return f"'{value}'", time.fromisoformat(value)


def binary(value: bytes) -> Value:
    return f"X'{value.hex()}'", value


def failed(literal: str, shown: str | None = None) -> Value:
    return f"'{literal}'", Failed(literal if shown is None else shown)


def texts_of(*values: str) -> list[Value]:
    return [text(value) for value in values]


class Bench:
    """The server with what the tests need: a second session to write with, and tables that are dropped."""

    def __init__(self, server) -> None:
        self.server = server
        self.tables: list[str] = []
        self.writer = self.connect()
        with self.writer.cursor() as cursor:
            # Lets zero dates, 2024-00-15 and 31 April be stored.
            cursor.execute("SET sql_mode = 'ALLOW_INVALID_DATES', time_zone = '+00:00'")
        [(version,)] = server.rows("SELECT VERSION()")
        self.mariadb = "MariaDB" in version
        self.version = tuple(int(part) for part in version.split("-")[0].split(".")[:2])

    def connect(self, **options):
        return pymysql.connect(**self.server.settings, charset="utf8mb4", autocommit=True, **options)

    def rows(self, sql: str) -> list[tuple]:
        return self.server.rows(sql)

    def write(self, sql: str) -> None:
        with self.writer.cursor() as cursor:
            cursor.execute(sql)

    def create(self, columns: dict[str, str], rows: Sequence[Sequence[Value]]) -> Relation:
        name = f"lpmy_{uuid.uuid4().hex[:16]}"
        definitions = ", ".join(f"{DIALECT.quote(column)} {kind}" for column, kind in columns.items())
        self.write(f"CREATE TABLE {name} ({definitions}) DEFAULT CHARSET = utf8mb4")
        self.tables.append(name)
        for start in range(0, len(rows), 100):
            values = ", ".join(f"({', '.join(sql for sql, _ in row)})" for row in rows[start : start + 100])
            self.write(f"INSERT INTO {name} VALUES {values}")
        return Relation(table=(name,))

    def close(self) -> None:
        for name in self.tables:
            self.write(f"DROP TABLE IF EXISTS {name}")
        self.writer.close()


@pytest.fixture(scope="module")
def bench(mysql):
    found = Bench(mysql)
    yield found
    found.close()


def nullable(kind: str) -> str:
    return f"{kind} NULL"  # without it, the first TIMESTAMP column of old servers is NOT NULL


def field(sql_type: str, how: How, name: str = "v") -> Field:
    return Field(Column(name, DIALECT.parse_type(sql_type)), how)


def column_texts(bench: Bench, sql_type: str, values: list[Value], how: How) -> list[str | None]:
    """The comparison text of each value, stored in a column of this type."""
    columns = {"id": "int", "v": nullable(sql_type)}
    relation = bench.create(columns, [(integer(index), value) for index, value in enumerate(values)])
    found = dict(bench.rows(f"SELECT id, {DIALECT.text(field(sql_type, how))} AS t FROM {relation.table[0]}"))
    return [found[index] for index in range(len(values))]


def expected(values: list[Value], how: How) -> list[str | None]:
    return [
        f"?{value.stored}" if isinstance(value, Failed) else reference.comparison_text(value, how)
        for _, value in values
    ]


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
    *[real(x) for x in (-8.0, -0.125, 1e300, -1e300, 1.7976931348623157e308, 0.0, 0.1, -0.1)],
    *[real(RANDOM.uniform(-1, 1) * 10.0 ** RANDOM.randint(-300, 300)) for _ in range(300)],
]
MEASURES = [
    NULL,
    *[real(x) for x in (0.0, 0.1, 1.005, -2.675, 123456789012.34, -9999999999.99, 1e-7, -1e-12, -1e-40, 100.0)],
    *[real(x) for x in (1e15, 999999.999999, 1e31, -9.999999999999999e31, 1e32, -1e32, 1e300, -1e300)],
    *[real(x) for x in (-2.1065635634023905e-13, -1.2345678901234567e-15, -1.2345678901234567e30)],
    *[real(round(RANDOM.uniform(-1e12, 1e12), 2)) for _ in range(60)],
    *[real(RANDOM.uniform(-1, 1) * 10.0 ** RANDOM.randint(-32, 33)) for _ in range(400)],
]
WIDE_FLOATS = [
    real(x)
    for x in (
        *(1234567890123456.0, 9007199254740991.0, 123456789012.34, 12345678901234.56, 1.0000005, 0.07, 1e-7, -0.07),
        *(-1234567890123456.0, -123456789012.34, 1e30, 1234567890123456789.0, 9.871243190953563e19),
    )
]
SINGLES = [
    NULL,
    *[single(x) for x in (16777216.0, 123456.789, 0.1, -0.1, 1e-10, 3.14159274, -3.14159274, 0.0, 1.5, -8.0, 0.125)],
    *[single(x) for x in (3.4e38, -3.4e38, 1.2e-38, 1e-45, -123456.789, 99999.96)],
    *[single(RANDOM.uniform(-1, 1) * 10.0 ** RANDOM.randint(-37, 37)) for _ in range(200)],
]
# What a FLOAT can be compared with. No exact ties: engines may round those differently.
FINER = [
    NULL,
    *[real(x) for x in (16777216.0, 123456.789, 0.1, 1e-10, 3.14159274, -3.14159274, 0.0, -0.1, 999999.9999999999)],
    *[real(x) for x in (1e300, -1e300, 1.7976931348623157e308, 1e-300, SMALLEST_NORMAL, 1234567.0, -99999.96)],
    *[real(RANDOM.uniform(-1, 1) * 10.0 ** RANDOM.randint(-300, 300)) for _ in range(200)],
    *[real(RANDOM.uniform(-1, 1) * 10.0 ** RANDOM.randint(-12, 12)) for _ in range(200)],
]
SIX = How(Family.FLOAT, six_digits=True)
UNICODE = ["", " ", "a", "a ", " a", "A", "\u00e9", "e\u0301", "\U0001f600", "a\U0001f468\u200d\U0001f469b"]
UNICODE += ["\u4e2d\u6587", "?", "NULL", "\x1e", "\x1f", "it's", 'say "x"', "back\\slash", "tab\there", "line\nbreak"]
UNICODE += ["\r\n", "nul\x00byte", "\\'", "%s", "\u00a0\u3000"]
STRINGS = [NULL, *texts_of(*UNICODE)]
LATIN = ["", "a", "a ", "A", "\u00e9", "\u00ff", "it's", "back\\slash", "tab\t"]

UNCONVERTIBLE = ["", " ", "N/A", "abc", "?", "1,000", "$5", "--1", "1.2.3", ".", "+", "-", "- 1", "1 2", "0x1A"]
UNCONVERTIBLE += ["12\n", "\t12", "12\x00", "12\x00abc", "NaN", "Infinity", "1e", "e5", "1e+", "1.5e2.5"]
NUMERIC_TEXT = ["12.5", "-7", "+8", ".25", "9.", " 42 ", "0", "-0", "-0.0000001", "2.6750000"]
NUMERIC_TEXT += ["123456789012345678.123456"]
NUMERIC_TEXT += ["0000000000000000000000000000000000000000000000012.5", "1." + "4" * 100, "9" * 32, "-" + "9" * 32]
TOO_LARGE = ["1" + "0" * 32, "9" * 39, "9" * 100, "9" * 32 + ".9999999"]
BOOLEAN_TEXT = ["", "2", "-", "maybe", "1", "0", "true", "FALSE", "Yes", "n", " t ", "tru"]
BOOLEAN_TEXT += ["t\n", "yes\x00", "\u00fdes"]
MOMENTS = [
    "2024-05-06 07:08:09.1234571 -08:00",
    "2024-05-06 15:08:09.1234571 +00:00",
    "2024-05-06 20:38:09.1234579 +05:30",
    "2024-05-06T20:38:09.123457+0530",
    "2024-05-06T15:08:09.123457Z",
    "2024-05-06 15:08:09.5 Z",
    "  2024-05-06 07:08:09.1234571 -08:00   ",
    "2024-05-06 07:08:09 -07:00",
    "2024-05-06 07:08:09.1234571",
    "2024-05-06T07:08:09",
    "2024-05-06 07:08   ",
    "2024-05-06T07:08",
    "2024-05-06",
    "1969-12-31 23:59:59.9999999 +00:00",
    "1969-12-31 16:00:00 -08:00",
    "1899-07-01 12:00:00 +14:00",
    "1582-10-10 12:00:00 -14:00",
    "0001-01-01 01:00:00 +01:00",
    "0001-01-01 00:00:00",
    "0004-02-29 00:00:00",
    "0999-12-31",
    "2000-02-29",
    "2024-02-29 23:59:59",
    "9999-12-31 23:59:59.9999999 +00:00",
    "9999-12-31 15:59:59 -08:00",
    "9999-12-31 23:59:59.9999999",
    "2037-06-01 12:00:00 +05:30",
    "2040-06-01 12:00:00 +05:30",
]
UNREADABLE_MOMENTS = ["", " ", "N/A", "Z", "+05:30", "-0800", "2024-05-06 +05:30", "2024-05-06Z"]
UNREADABLE_MOMENTS += ["2024-05-06 07:08+05:30", "2024-05-06 07:08Z", "2024-05-06 07 +05:30", "07:08:09 -08:00"]
UNREADABLE_MOMENTS += ["2024-05-06 07:08:09 America/New_York", "2024-05-06 07:08:09 UTC", "2024-05-06 07:08:09 -08"]
UNREADABLE_MOMENTS += ["2024-05-06 07:08:09 +5:30", "2024-05-06 07:08:09z", "2024-05-06 07:08:09 +15:00"]
UNREADABLE_MOMENTS += ["2024-05-06 07:08:09 +14:30", "2024-05-06 07:08:09 +05:60", "2024-05-06 07:08:09 -08:00 x"]
UNREADABLE_MOMENTS += ["2024-05-06 07:08:09.", "2024-05-06 07:08:09.12345678", "2024-05-06 07:08:09:123"]
UNREADABLE_MOMENTS += ["2024-05-06 24:00:00", "2024-05-06 07:60:00", "2024-05-06 07:08:60", "0000-12-15 04:45:51"]
UNREADABLE_MOMENTS += ["0000-04-30", "2024-5-6 07:08:09", "2024-02-30 07:08:09 Z", "2024-04-31", "2023-02-29"]
UNREADABLE_MOMENTS += ["1900-02-29", "2024-13-01", "2024-00-15", "0000-00-00", "2024-05-06 07:08:09\n"]
UNREADABLE_MOMENTS += ["2024-05-06\t07:08:09", "20240506", "03/04/2024", "2024-05-06 07:08:09\x00"]
UNREADABLE_MOMENTS += ["\u0662\u0660\u0662\u0664-05-06"]
# Instants outside the years 1 to 9999, which SQL Server can't hold.
UNREADABLE_MOMENTS += ["9999-12-31 23:59:59 -08:00", "0001-01-01 00:00:00 +01:00"]
TIMES_OF_DAY = ["00:00", "07:08", "07:08:09", "  07:08:09.5  ", "07:08:09.1234571", "23:59:59.9999999"]
UNREADABLE_TIMES = ["", " ", "N/A", "07", "7:08", "07:8", "07:08:9", "24:00", "24:00:00", "25:00", "07:60", "07:08:60"]
UNREADABLE_TIMES += ["07:08:09.", "07:08:09.12345678", "07:08:09:123", "07:08 PM", "07:08:09Z", "07:08:09 -08:00"]
UNREADABLE_TIMES += ["1970-01-01 07:08", "T07:08", "07.08", "07:08\n", "07:08\x00", "-07:08", "\u0661\u0662:00"]

DATES = [
    NULL,
    *[day(v) for v in ("0001-01-01", "0004-02-29", "1000-01-01", "1582-10-10", "1969-12-31", "1970-01-01")],
    day("2000-02-29"),
    day("9999-12-31"),
]
BAD_DATES = [failed(v) for v in ("0000-00-00", "2024-00-15", "2024-05-00", "2024-04-31", "2023-02-29", "0000-01-05")]
DATETIMES = [
    NULL,
    *[moment(v) for v in ("2026-03-08 02:30:00", "0001-01-01 00:00:00", "9999-12-31 23:59:59.999999")],
    *[moment(v) for v in ("1969-12-31 23:59:59.999999", "1970-01-01 00:00:00.000001", "2024-02-29 07:08:09.5")],
]
BAD_DATETIMES = [
    failed(v, f"{v}.000000")
    for v in ("0000-00-00 00:00:00", "2024-00-15 10:00:00", "2024-04-31 10:00:00", "0000-05-05 10:00:00")
]
TIMESTAMPS = [
    NULL,
    *[instant(v) for v in ("1970-01-01 00:00:01", "2026-03-08 02:30:00.123456", "2026-11-01 01:30:00")],
    instant("2038-01-19 03:14:07.999999"),
]
ZERO_TIMESTAMP = failed("0000-00-00 00:00:00", "0000-00-00 00:00:00.000000")
TIMES = [NULL, *[clock(v) for v in ("00:00:00", "00:00:00.000001", "12:34:56.500000", "23:59:59.999999")]]
BAD_TIMES = [
    failed("-00:00:00.500000", "-00:00:00.500000"),
    failed("-01:00:00", "-01:00:00.000000"),
    failed("24:00:00", "24:00:00.000000"),
    failed("838:59:59", "838:59:59.000000"),
]
BINARIES = [NULL, *[binary(v) for v in (b"", b"\x00", b"\x00\x00", b"\xff\x10", bytes(range(256)))]]


def decimals(precision: int, scale: int) -> list[Value]:
    unit = Decimal(1).scaleb(-scale)
    largest = Decimal((0, (9,) * precision, -scale))  # built exactly: arithmetic would round to 28 digits
    values = [Decimal(0), unit, -unit, largest, largest.copy_negate()]
    return [NULL, *[number(f"{value:f}") for value in values]]


def float_7_4(*values: float) -> list[Value]:
    return [NULL, *[single(x, ".4f") for x in values]]


def numbers(sql_type: str, values: list[Value], scale: int = 0):
    return sql_type, values, How(Family.NUMBER, scale=scale)


def integers(sql_type: str, *values: int, scale: int = 0):
    return numbers(sql_type, [NULL, *[integer(value) for value in values]], scale)


CASES = {
    **{
        f"decimal({p},{s})": numbers(f"decimal({p},{s})", decimals(p, s), s)
        for p, s in [(9, 0), (18, 2), (20, 7), (38, 6), (38, 10), (38, 18)]
    },
    "decimal at a larger scale": numbers("decimal(18,2)", decimals(18, 2), 9),
    "decimal rounded": numbers(
        "decimal(20,10)",
        [number(v) for v in ("-0.0000000001", "0.005", "-0.005", "-0.0049999999", "999999999.9999999999")],
        2,
    ),
    "decimal above 30 decimals": numbers(
        "decimal(10,4)", [NULL, *[number(v) for v in ("0", "0.0001", "-0.0001", "999.9999", "-999.9999")]], 35
    ),
    "decimal(65,30)": numbers("decimal(65,30)", [*decimals(38, 30), number("9" * 34 + "." + "5" * 30)], 3),
    "decimal(65,30) at 30": numbers(
        "decimal(65,30)", [number("0." + "0" * 29 + "1"), number("-99999999." + "9" * 30), NULL], 30
    ),
    "decimal unsigned zerofill": numbers("decimal(10,2) unsigned zerofill", [NULL, number("0"), number("1.5")], 2),
    "tinyint": integers("tinyint", -128, 0, 127),
    "tinyint(1)": integers("tinyint(1)", -1, 0, 1, 2),
    "tinyint unsigned": integers("tinyint unsigned", 0, 255),
    "smallint unsigned": integers("smallint unsigned", 0, 65535),
    "mediumint": integers("mediumint", -8388608, 8388607),
    "int": integers("int", -(2**31), 2**31 - 1, 0),
    "int unsigned": integers("int unsigned", 0, 2**32 - 1),
    "bigint": integers("bigint", -(2**63), -1, 0, 2**63 - 1),
    "bigint unsigned": integers("bigint unsigned", 0, 2**64 - 1),
    "bigint unsigned with decimals": integers("bigint unsigned", 0, 2**64 - 1, scale=6),
    "int zerofill": integers("int(8) unsigned zerofill", 0, 42, 123456789),
    "bigint zerofill with decimals": integers("bigint zerofill", 0, 42, scale=2),
    "int with decimals": integers("int", -(2**31), 0, 7, scale=2),
    "year": integers("year", 0, 1901, 2024, 2155),
    "year with decimals": integers("year", 0, 2024, scale=2),
    "bit as number": numbers("bit(1)", [NULL, ("b'0'", 0), ("b'1'", 1)], 2),
    "double as number 0": numbers("double", MEASURES, 0),
    "double as number 6": numbers("double", MEASURES, 6),
    "double as number 10": numbers("double", MEASURES, 10),
    "double as number 30": numbers("double", [v for v in MEASURES if v[1] is None or abs(v[1]) < 1e7], 30),
    "float as number": numbers("float", SINGLES, 6),
    "float(7,4) as number": numbers("float(7,4)", float_7_4(1.1, -2.5, 999.9999, 0.0), 6),
    "16 digits as number 6": numbers("double", WIDE_FLOATS, 6),
    "16 digits as number 0": numbers("double", WIDE_FLOATS, 0),
    "text as number": numbers("varchar(120)", [NULL, *texts_of(*UNCONVERTIBLE, *NUMERIC_TEXT, *TOO_LARGE)], 6),
    "text as number at 0": numbers("varchar(60)", [NULL, *texts_of("7.5", "-7.5", "-0.4", "99999999999999999999")], 0),
    "text as number above 6": numbers("text", [NULL, *texts_of("N/A", "0.00000001", "-3", "")], 8),
    "char as number": numbers("char(12)", [NULL, *texts_of("12.5", "-7", "")], 6),
    "latin1 as number": numbers("varchar(9) character set latin1", [NULL, *texts_of("12.5", "\u00e9")], 6),
    "bit": ("bit(1)", [NULL, ("b'0'", False), ("b'1'", True)], How(Family.BOOLEAN)),
    "text as boolean": ("varchar(10)", [NULL, *texts_of(*BOOLEAN_TEXT)], How(Family.BOOLEAN)),
    "date": ("date", DATES, How(Family.DATE)),
    "bad dates": ("date", BAD_DATES, How(Family.DATE)),
    "date as timestamp": ("date", DATES, How(Family.TIMESTAMP)),
    "bad date as timestamp": ("date", BAD_DATES, How(Family.TIMESTAMP)),
    "datetime": ("datetime(6)", DATETIMES, How(Family.TIMESTAMP)),
    "datetime(0)": ("datetime", [NULL, moment("2026-03-08 02:30:00")], How(Family.TIMESTAMP)),
    "bad datetime": ("datetime(6)", BAD_DATETIMES, How(Family.TIMESTAMP)),
    "datetime beside an instant": ("datetime(6)", DATETIMES, How(Family.TIMESTAMP, time_zone="America/New_York")),
    "timestamp": ("timestamp(6)", [*TIMESTAMPS, ZERO_TIMESTAMP], How(Family.TIMESTAMP)),
    "text as timestamp": ("varchar(60)", [NULL, *texts_of(*MOMENTS, *UNREADABLE_MOMENTS)], How(Family.TIMESTAMP)),
    "char as timestamp": ("char(45)", [NULL, *texts_of("2024-05-06 07:08:09Z", "2024-05-06")], How(Family.TIMESTAMP)),
    "text that needs an offset": (
        "varchar(60)",
        [NULL, *texts_of("2024-05-06 07:08:00 +00:00", "2024-05-06 07:08:00", "2024-05-06", "")],
        How(Family.TIMESTAMP, needs_offset=True),
    ),
    "time": ("time(6)", TIMES, How(Family.TIME)),
    "bad time": ("time(6)", BAD_TIMES, How(Family.TIME)),
    "time(0)": ("time", [NULL, clock("23:59:59")], How(Family.TIME)),
    "datetime as time": ("datetime(6)", DATETIMES, How(Family.TIME)),
    "bad datetime as time": ("datetime(6)", BAD_DATETIMES, How(Family.TIME)),
    "timestamp as time": ("timestamp(6)", [*TIMESTAMPS, ZERO_TIMESTAMP], How(Family.TIME)),
    "text as time": ("varchar(30)", [NULL, *texts_of(*TIMES_OF_DAY, *UNREADABLE_TIMES)], How(Family.TIME)),
    "varchar": ("varchar(50)", STRINGS, How(Family.TEXT)),
    "varchar binary collation": ("varchar(50) collate utf8mb4_bin", STRINGS, How(Family.TEXT)),
    "latin1": ("varchar(50) character set latin1", [NULL, *texts_of(*LATIN)], How(Family.TEXT)),
    "utf8mb3": ("varchar(50) character set utf8mb3", [NULL, *texts_of(*LATIN, "\u4e2d\u6587")], How(Family.TEXT)),
    "utf16": ("varchar(50) character set utf16", STRINGS, How(Family.TEXT)),
    "longtext": ("longtext", [*STRINGS, text("x" * 100_000)], How(Family.TEXT)),
    "char": ("char(5)", [NULL, *texts_of("", "a", "a  ", " a", "abc")], How(Family.TEXT, trim=True)),
    "text trimmed": ("varchar(9)", [NULL, *texts_of("", " ", "a  ", "a b ", "tab\t ")], How(Family.TEXT, trim=True)),
    "enum": ("enum('a','B c','')", [NULL, *texts_of("a", "B c", "")], How(Family.TEXT)),
    "set": ("set('x','y')", [NULL, *texts_of("", "x", "x,y")], How(Family.TEXT)),
    "json": ("json", [NULL, *texts_of('{"a": "\u00e9"}', "[1, 2]", '"x"', "null")], How(Family.TEXT)),
    "guid": (
        "char(36)",
        [NULL, *texts_of("0F8FAD5B-D9CB-469F-A165-70867728950E", "00000000-0000-0000-0000-000000000000")],
        How(Family.GUID),
    ),
    "text as guid": ("varchar(200)", [NULL, *texts_of("0F8FAD5B  ", "a" + " " * 100 + "x")], How(Family.GUID)),
    "varbinary": ("varbinary(300)", BINARIES, How(Family.BINARY)),
    "blob": ("blob", [*BINARIES, binary(b"\xab" * 60_000)], How(Family.BINARY)),
    "binary": ("binary(4)", [NULL, binary(b"\x00\x00\x00\x00"), binary(b"\x01\x02\x03\x04")], How(Family.BINARY)),
    "double": ("double", DOUBLES, How(Family.FLOAT)),
    "float": ("float", SINGLES, SIX),
    "float unsigned": ("float unsigned", [NULL, single(16777216.0), single(3.14159274), single(0.0)], SIX),
    "float(7,4)": ("float(7,4)", float_7_4(1.1, -2.5, 999.9999, 3.14159274, 0.0, -0.0001), SIX),
    "double beside a float": ("double", FINER, SIX),
    "text beside a float": (
        "varchar(60)",
        [NULL, *texts_of("16777216", "123456.789", " 3.14159274 ", "-1e-10", "0", "1e300", "0.1", "N/A", "")],
        SIX,
    ),
    "text as float": (
        "varchar(60)",
        [
            NULL,
            *texts_of(*[v for v in UNCONVERTIBLE if v not in ("NaN", "Infinity")]),
            *texts_of("0.1", "-8", "0.125", "1e300", " 2.5 ", "1e-400", "5e-324", "9007199254740993", "." + "3" * 40),
        ],
        How(Family.FLOAT),
    ),
}


@pytest.mark.parametrize("case", CASES)
def test_text_matches_reference(bench, case):
    sql_type, values, how = CASES[case]
    found = column_texts(bench, sql_type, values, how)
    if case == "json":  # written back in the server's own form
        stored = dict(bench.rows(f"SELECT id, CONVERT(v USING utf8mb4) FROM {bench.tables[-1]}"))
        assert found == [stored[index] for index in range(len(values))]
        return
    assert found == expected(values, how)


@pytest.mark.parametrize("sql_type", ["double(10,5)", "double(5,2)", "double(8,0)", "double(15,10)", "real(30,4)"])
@pytest.mark.parametrize("how", [How(Family.FLOAT), How(Family.NUMBER, scale=6)], ids=["float", "number"])
def test_fixed_decimals_are_compared_as_clients_get_them(bench, sql_type, how):
    """The server rounds what it stores, and the rounded double isn't always the nearest one to what it shows."""
    precision, decimals = map(int, re.findall("[0-9]+", sql_type))
    largest = 10.0 ** min(precision - decimals, 15) / 2
    values = [RANDOM.uniform(-largest, largest) for _ in range(300)] + [RANDOM.uniform(-1, 1) for _ in range(300)]
    relation = bench.create({"v": sql_type}, [(real(value),) for value in [*values, 0.0]])
    text = DIALECT.text(field(sql_type, how))
    rows = bench.rows(f"SELECT v, {text} FROM {relation.table[0]}")
    assert len(rows) == 601
    assert [found for _, found in rows] == [reference.comparison_text(shown, how) for shown, _ in rows]


def test_values_without_a_reference(bench):
    """Where Spark reads more than the reference, or no other engine can hold the value."""
    exponents = ["1e2", "-1.5E+3", " 25e-1 ", "1e-400", "0e999", "1e999", "1e32", "1e31", "-1e70", "1" * 31 + "e1"]
    how = How(Family.NUMBER, scale=6)
    found = column_texts(bench, "varchar(60)", texts_of(*exponents, "\u0661\u0662"), how)
    assert found == [
        "100.000000",
        "-1500.000000",
        "2.500000",
        "0.000000",
        "0.000000",
        "?1e999",
        "?1e32",
        "1" + "0" * 31 + ".000000",
        "?-1e70",
        "?" + "1" * 31 + "e1",
        "?\u0661\u0662",
    ]
    assert column_texts(bench, "varchar(30)", texts_of("1e999", "-1e999"), How(Family.FLOAT)) == ["?1e999", "?-1e999"]
    wide = [number("9" * 65), number("1" + "0" * 40)]
    assert column_texts(bench, "decimal(65,0)", wide, How(Family.NUMBER)) == ["9" * 65, "1" + "0" * 40]
    found = column_texts(bench, "decimal(65,0)", [*wide, number("5")], How(Family.NUMBER, scale=6))
    assert found == ["?" + "9" * 65, "1" + "0" * 40 + ".000000", "5.000000"]
    # More than 30 decimals can't be held, so nothing is rounded away without a word.
    how = How(Family.NUMBER, scale=35)
    long = "1." + "0" * 33 + "1"
    assert column_texts(bench, "varchar(60)", texts_of(long, "0.5"), how) == [f"?{long}", "0.5" + "0" * 34]
    assert column_texts(bench, "double", [real(1e-20)], how) == ["?" + reference.float_bits(1e-20)]


def has_zone_tables(bench: Bench) -> bool:
    return bench.rows("SELECT CONVERT_TZ('2024-01-01', '+00:00', 'America/New_York')") != [(None,)]


def test_text_with_an_offset_in_a_time_zone(bench):
    """Without zone tables, or outside the years they cover, an offset is reported rather than guessed."""
    clocks = ["2026-03-08 02:30:00", "1969-07-01", "9999-12-31 23:59:59.9999999"]
    offsets = ["2026-03-08 07:30:00.5 Z", "2026-11-01 01:30:00 -05:00"]
    offsets += ["1960-01-01 00:00:00 Z", "2040-01-01 00:00:00 Z"]  # outside the years CONVERT_TZ covers
    values = [None, *clocks, *offsets, "N/A", ""]
    how = How(Family.TIMESTAMP, time_zone="America/New_York")
    constants = [NULL if value is None else text(value) for value in values]
    wanted = [reference.comparison_text(value, how) for value in values]
    first_offset = 1 + len(clocks)
    for index in range(first_offset + (2 if has_zone_tables(bench) else 0), first_offset + len(offsets)):
        wanted[index] = f"?{values[index]}"
    assert column_texts(bench, "varchar(40)", constants, how) == wanted


def test_an_offset_is_applied_in_a_zone_the_server_knows(bench):
    """A numeric zone needs no tables, so this runs the conversion everywhere."""
    how = How(Family.TIMESTAMP, time_zone="+05:30")
    found = column_texts(bench, "varchar(40)", texts_of("2026-03-08 07:30:00.1234567 -01:00"), how)
    assert found == [reference.comparison_text(datetime(2026, 3, 8, 14, 0, 0, 123456), How(Family.TIMESTAMP))]


def test_mariadb_uuid(bench):
    if not bench.mariadb or bench.version < (10, 7):
        pytest.skip("only MariaDB 10.7 and later have a uuid type")
    values = [NULL, *texts_of("0F8FAD5B-D9CB-469F-A165-70867728950E")]
    how = How(Family.GUID)
    assert column_texts(bench, "uuid", values, how) == expected(values, how)


def test_parse_type_reads_what_the_server_reports(bench):
    kinds = sorted({sql_type for sql_type, _, _ in CASES.values()})
    columns = {f"c{index}": nullable(kind) for index, kind in enumerate(kinds)}
    relation = bench.create(columns, [])
    reported = dict(
        bench.rows(
            "SELECT column_name, column_type FROM information_schema.columns "
            f"WHERE table_schema = DATABASE() AND table_name = '{relation.table[0]}'"
        )
    )
    for index, kind in enumerate(kinds):
        found, wanted = DIALECT.parse_type(reported[f"c{index}"]), DIALECT.parse_type(kind.split(" character ")[0])
        if kind == "json" and bench.mariadb:
            wanted = DIALECT.parse_type("longtext")
        assert found.family is wanted.family is not Family.OTHER, reported[f"c{index}"]
        assert (found.scale, found.whole_max, found.fixed, found.six_digits) == (
            wanted.scale,
            wanted.whole_max,
            wanted.fixed,
            wanted.six_digits,
        )


COLUMNS = {
    "id": "bigint",
    "amount": "decimal(18,2)",
    "ratio": "double",
    "approx": "float",
    "name": "varchar(40)",
    "code": "char(6) character set latin1",
    "born": "date",
    "seen": "datetime(6)",
    "stamped": "timestamp(6)",
    "at": "time(6)",
    "flag": "bit(1)",
    "blob": "varbinary(8)",
    "typed_number": "varchar(30) collate utf8mb4_bin",
    "typed_moment": "varchar(40) character set utf8mb3",
}
HOWS = {
    "id": How(Family.NUMBER),
    "amount": How(Family.NUMBER, scale=2),
    "ratio": How(Family.FLOAT),
    "approx": SIX,
    "name": How(Family.TEXT),
    "code": How(Family.TEXT, trim=True),
    "born": How(Family.DATE),
    "seen": How(Family.TIMESTAMP),
    "stamped": How(Family.TIMESTAMP),
    "at": How(Family.TIME),
    "flag": How(Family.BOOLEAN),
    "blob": How(Family.BINARY),
    "typed_number": How(Family.NUMBER, scale=6),
    "typed_moment": How(Family.TIMESTAMP),
}
BUCKETS = 7


def random_row(index: int) -> tuple[Value, ...]:
    def maybe(value: Value) -> Value:
        return NULL if RANDOM.random() < 0.1 else value

    def word(alphabet: str, longest: int) -> str:
        return "".join(RANDOM.choice(alphabet) for _ in range(RANDOM.randint(0, longest)))

    born = date(2000, 1, 1) + timedelta(days=RANDOM.randint(-20000, 20000))
    seen = datetime(2026, 1, 1) + timedelta(microseconds=RANDOM.randint(-(10**15), 10**15))
    stamped = datetime(2000, 1, 1) + timedelta(microseconds=RANDOM.randint(0, 10**15))
    at = datetime(2000, 1, 1) + timedelta(microseconds=RANDOM.randint(0, 86_399_999_999))
    flag = RANDOM.random() < 0.5
    typed_number = RANDOM.choice(["", "N/A", "12.5", " -7 ", "1,000", str(RANDOM.randint(-(10**12), 10**12)) + ".25"])
    typed_moment = RANDOM.choice(["", "N/A", seen.isoformat(), f"{seen.isoformat(sep=' ')} +05:30", born.isoformat()])
    return (
        integer(index),
        maybe(number(f"{Decimal(RANDOM.randint(-(10**9), 10**9)).scaleb(-2):f}")),
        maybe(real(RANDOM.uniform(-1e6, 1e6))),
        maybe(single(RANDOM.uniform(-1e6, 1e6))),
        maybe(text(word("abc \u00e9\U0001f600'\\\t\n\"", 12))),
        maybe(text(word("ab\u00e9'", 6).rstrip(" "))),
        maybe(day(born.isoformat())),
        maybe(moment(seen.isoformat(sep=" "))),
        maybe(instant(stamped.isoformat(sep=" "))),
        maybe(clock(at.time().isoformat())),
        maybe((f"b'{int(flag)}'", flag)),
        maybe(binary(RANDOM.randbytes(RANDOM.randint(0, 8)))),
        maybe(text(typed_number)),
        maybe(text(typed_moment)),
    )


ROWS = [random_row(index) for index in range(400)]
STORED = [[value for _, value in row] for row in ROWS]
FIELDS = [field(kind, HOWS[name], name) for name, kind in COLUMNS.items()]


@pytest.fixture(scope="module")
def table(bench):
    return bench.create({name: nullable(kind) for name, kind in COLUMNS.items()}, ROWS)


def hashed(rows: list[list], keys: int, encoding: str) -> list[tuple[str, str]]:
    """(key_hash, row_hash) when the first `keys` columns are the key. 0 means the whole row."""
    hows = list(HOWS.values())
    result = []
    for row in rows:
        row_hash = reference.row_hash(row, hows, encoding)
        result.append((reference.row_hash(row[:keys], hows[:keys], encoding) if keys else row_hash, row_hash))
    return result


def buckets_of(rows: list[tuple]) -> dict[int, tuple[int, int]]:
    return {int(bucket): (int(count), int(total)) for bucket, count, total in rows}


@pytest.mark.parametrize("encoding", ENCODINGS)
@pytest.mark.parametrize("keys", [0, 1, 2])
def test_buckets_query(bench, table, keys, encoding):
    query = DIALECT.using(encoding).buckets_query(table, FIELDS[:keys], FIELDS, BUCKETS)
    assert buckets_of(bench.rows(query)) == reference.bucket_rows(hashed(STORED, keys, encoding), BUCKETS)


@pytest.mark.parametrize("encoding", ENCODINGS)
@pytest.mark.parametrize("keys", [0, 1])
def test_hashes_query(bench, table, keys, encoding):
    chosen = [1, 4]
    window = DIALECT.before(FIELDS[0].column, Decimal(200))
    query = DIALECT.using(encoding).hashes_query(table, FIELDS[:keys], FIELDS, BUCKETS, chosen, in_window=window)
    assert sorted(bench.rows(query)) == sorted(
        (key_hash, row_hash, int(index < 200))
        for index, (key_hash, row_hash) in enumerate(hashed(STORED, keys, encoding))
        if reference.bucket(key_hash, BUCKETS) in chosen
    )


@pytest.mark.parametrize("encoding", ENCODINGS)
@pytest.mark.parametrize("keys", [0, 1])
def test_values_query(bench, table, keys, encoding):
    hows = list(HOWS.values())
    picked = [3, 77, 250]
    key_hashes = [hashed(STORED, keys, encoding)[index][0] for index in picked]
    query = DIALECT.using(encoding).values_query(table, FIELDS[:keys], FIELDS, [key_hashes[0].upper(), *key_hashes[1:]])
    assert {key_hash: values for key_hash, *values in bench.rows(query)} == {
        key_hash: [reference.comparison_text(v, how) for v, how in zip(STORED[index], hows, strict=True)]
        for index, key_hash in zip(picked, key_hashes, strict=True)
    }


def totals_wanted(encoding: str) -> tuple[list[Metric], list]:
    """Every metric of every column, and what the reference makes of the stored rows."""
    by_name = {f.column.name: f for f in FIELDS}
    wanted: list[tuple[str, str]] = []
    wanted += [
        (kind, name)
        for name in ("amount", "ratio", "approx", "typed_number")
        for kind in ("sum", "min", "max", "nulls")
    ]
    wanted += [("sum", "flag"), ("nulls", "flag")]
    wanted += [(kind, name) for name in ("born", "seen", "stamped", "at") for kind in ("min", "max", "nulls")]
    wanted += [(kind, name) for name in ("name", "code", "blob") for kind in ("length", "nulls")]
    metrics = [Metric("rows"), *[Metric(kind, by_name[name]) for kind, name in wanted]]
    values: list = [len(ROWS)]
    for kind, name in wanted:
        index = list(COLUMNS).index(name)
        stored = [row[index] for row in STORED if row[index] is not None]
        if kind == "nulls":
            values.append(len(ROWS) - len(stored))
            continue
        how = HOWS[name]
        if name in ("ratio", "approx"):
            converted = stored
        elif kind == "length":
            units = 2 if encoding == "utf-16le" else 1
            converted = [
                len(v) if name == "blob" else len(reference.comparison_text(v, how).encode(encoding)) // units
                for v in stored
            ]
            kind = "sum"
        else:
            texts = [reference.comparison_text(v, how) for v in stored]
            converted = [Decimal(t) for t in texts if not t.startswith("?")]
        values.append({"sum": sum, "min": min, "max": max}[kind](converted))
    return metrics, values


def assert_totals(found: tuple, metrics: list[Metric], wanted: list) -> None:
    for metric, value, correct in zip(metrics, found, wanted, strict=True):
        if metric.field is not None and metric.field.column.name in ("ratio", "approx") and metric.kind == "sum":
            assert float(value) == pytest.approx(correct, rel=1e-9)
        else:
            assert Decimal(str(value)) == Decimal(str(correct)), (metric.kind, metric.field)


@pytest.mark.parametrize("encoding", ENCODINGS)
def test_totals_query(bench, table, encoding):
    metrics, wanted = totals_wanted(encoding)
    [found] = bench.rows(DIALECT.using(encoding).totals_query(table, metrics))
    assert_totals(found, metrics, wanted)


def test_every_query_works_as_a_derived_table(bench, table):
    relation = Relation(query=f"SELECT * FROM {table.table[0]} -- all of it", filter="id < 300 -- some of it")
    buckets = DIALECT.buckets_query(relation, FIELDS[:1], FIELDS, BUCKETS, where="id >= 100 -- and this")
    wanted = reference.bucket_rows(hashed(STORED[100:300], 1, "utf-8"), BUCKETS)
    assert buckets_of(bench.rows(buckets)) == wanted
    assert buckets_of(bench.rows(f"SELECT * FROM ({buckets}) AS q")) == wanted
    hashes = DIALECT.hashes_query(relation, FIELDS[:1], FIELDS, 1, [0], in_window="id < 200 -- early ones")
    assert sorted(bench.rows(f"SELECT * FROM ({hashes}) AS q")) == sorted(bench.rows(hashes))
    assert bench.rows(f"SELECT SUM(in_window) AS n FROM ({hashes}) AS q") == [(200,)]
    values = DIALECT.values_query(relation, FIELDS[:1], FIELDS, [hashed(STORED, 1, "utf-8")[5][0]])
    assert bench.rows(f"SELECT * FROM ({values}) AS q") == bench.rows(values) != []
    metrics, _ = totals_wanted("utf-8")
    totals = DIALECT.totals_query(relation, metrics)
    assert bench.rows(f"SELECT * FROM ({totals}) AS q") == bench.rows(totals)


def test_a_query_of_constants_is_hashed_like_a_table(bench):
    """The server may work out parts of a query of constants before reading it. The overflow error must wait."""
    fields = [field("int", How(Family.NUMBER), "id"), field("varchar(1)", How(Family.TEXT), "v")]
    relation = Relation(query="SELECT 1 AS id, NULL AS v UNION ALL SELECT 2, 'x'")
    one = Relation(query="SELECT 1 AS id, 'x' AS v")
    for rows, source in (([[1, None], [2, "x"]], relation), ([[1, "x"]], one)):
        query = DIALECT.hashes_query(source, fields[:1], fields, 1, [0])
        found = sorted(row_hash for _, row_hash, _ in bench.rows(query))
        assert found == sorted(reference.row_hash(row, [f.how for f in fields], "utf-8") for row in rows)


ORDINARY = ["ANSI_QUOTES,NO_BACKSLASH_ESCAPES,PIPES_AS_CONCAT", "PAD_CHAR_TO_FULL_LENGTH,HIGH_NOT_PRECEDENCE"]
SETTINGS = {
    **{f"sql_mode {mode or 'empty'}": f"sql_mode = '{mode}'" for mode in ["", "ANSI", "TRADITIONAL", *ORDINARY]},
    "sql_mode unsigned": "sql_mode = 'NO_UNSIGNED_SUBTRACTION,IGNORE_SPACE'",
    "sql_mode oracle": "sql_mode = 'ORACLE'",
    "sql_mode empty string is null": "sql_mode = 'EMPTY_STRING_IS_NULL'",
    "sql_mode oracle, empty string is null": "sql_mode = 'ORACLE,EMPTY_STRING_IS_NULL'",
    "sql_mode truncate fractions": "sql_mode = 'TIME_TRUNCATE_FRACTIONAL'",
    "sql_mode round fractions": "sql_mode = 'TIME_ROUND_FRACTIONAL'",
    "time_zone east": "time_zone = '+05:30'",
    "time_zone west": "time_zone = '-08:00'",
    "names latin1": "NAMES latin1",
    "names utf8mb3": "NAMES utf8mb3",
    "connection latin1": "character_set_connection = latin1",
    "results latin1": "character_set_results = latin1",
    "connection utf8mb3": "character_set_connection = utf8mb3, character_set_results = utf8mb3",
    "collation bin": "NAMES utf8mb4 COLLATE utf8mb4_bin",
    "collation unicode": "collation_connection = utf8mb4_unicode_ci",
    "div_precision_increment 0": "div_precision_increment = 0",
    "div_precision_increment 30": "div_precision_increment = 30",
    "small limits": "max_sort_length = 8, group_concat_max_len = 4",
    "lc_time_names": "lc_time_names = 'de_DE'",
    "sql_auto_is_null": "sql_auto_is_null = 1",
}
MARIADB_ONLY = {"sql_mode oracle", "sql_mode empty string is null", "sql_mode oracle, empty string is null"}
MARIADB_ONLY |= {"sql_mode round fractions"}
# Where the results come back in a character set that lacks some characters of the data.
NARROW_RESULTS = {"names latin1", "names utf8mb3", "results latin1", "connection utf8mb3"}


@pytest.mark.parametrize("name", SETTINGS)
def test_session_settings_change_nothing(bench, table, name):
    if name in MARIADB_ONLY and not bench.mariadb:
        pytest.skip("MariaDB only")
    if name == "sql_mode truncate fractions" and (bench.mariadb or bench.version < (8, 0)):
        pytest.skip("MySQL 8 only")
    hows = list(HOWS.values())
    chosen = list(range(BUCKETS))
    hashes = hashed(STORED, 1, "utf-8")
    wide = hashed(STORED, 1, "utf-16le")
    picked = [3, 77, 250]
    metrics, totals = totals_wanted("utf-8")
    # Rows with empty text and NULL are what the odd modes treat differently.
    cutoff = datetime(2026, 1, 1, tzinfo=UTC)
    column = next(f.column for f in FIELDS if f.column.name == "stamped")
    early = sum(row[8] is None or row[8] < cutoff for row in STORED)
    # A client doesn't follow a SET, so where results come in another character set it gets the bytes.
    narrow = name in NARROW_RESULTS
    connection = bench.connect()
    try:
        with connection.cursor() as cursor:

            def rows(sql: str) -> list[tuple]:
                cursor.execute(sql)
                return list(cursor.fetchall())

            cursor.execute(f"SET {SETTINGS[name]}")
            if narrow:  # A client doesn't follow a SET by itself.
                connection.encoding = "latin-1" if "latin1" in SETTINGS[name] else "utf-8"
            for encoding, wanted in (("utf-8", hashes), ("utf-16le", wide)):
                query = DIALECT.using(encoding).hashes_query(table, FIELDS[:1], FIELDS, BUCKETS, chosen)
                assert sorted(rows(query)) == sorted((key, row, 1) for key, row in wanted), encoding
                buckets = DIALECT.using(encoding).buckets_query(table, FIELDS[:1], FIELDS, BUCKETS)
                assert buckets_of(rows(buckets)) == reference.bucket_rows(wanted, BUCKETS)
            query = DIALECT.values_query(table, FIELDS[:1], FIELDS, [hashes[index][0] for index in picked])
            found = {key_hash: values for key_hash, *values in rows(query)}
            for index in picked:
                for value, stored, how, sql_name in zip(
                    found[hashes[index][0]], STORED[index], hows, COLUMNS, strict=True
                ):
                    if not (name in NARROW_RESULTS and sql_name in ("name", "code")):
                        assert value == reference.comparison_text(stored, how), sql_name
            [values] = rows(DIALECT.totals_query(table, metrics))
            assert_totals(values, metrics, totals)
            source = table.table[0]
            assert rows(f"SELECT COUNT(*) FROM {source} WHERE {DIALECT.before(column, cutoff)}") == [(early,)]
            late = len(ROWS) - early
            assert rows(f"SELECT COUNT(*) FROM {source} WHERE {DIALECT.since(column, cutoff)}") == [(late,)]
            for case in ("text as number", "text as timestamp", "text as time", "text as boolean", "char", "double"):
                sql_type, stored_values, how = CASES[case]
                relation = bench.create(
                    {"id": "int", "v": nullable(sql_type)},
                    [(integer(index), value) for index, value in enumerate(stored_values)],
                )
                query = DIALECT.hashes_query(
                    relation, [field("int", How(Family.NUMBER), "id")], [field(sql_type, how)], 1, [0]
                )
                assert sorted(row_hash for _, row_hash, _ in rows(query)) == sorted(
                    reference.sha256(reference.NULL if t is None else t, "utf-8") for t in expected(stored_values, how)
                ), case
    finally:
        connection.close()


@pytest.mark.parametrize(
    ("sql_type", "stored", "cutoff"),
    [
        (
            "datetime(6)",
            [moment("2026-03-08 07:29:59.999999"), moment("2026-03-08 07:30:00")],
            datetime(2026, 3, 8, 7, 30),
        ),
        (
            "timestamp(6)",
            [instant("2026-03-08 07:29:59.999999"), instant("2026-03-08 07:30:00")],
            datetime(2026, 3, 8, 7, 30, tzinfo=UTC),
        ),
        ("date", [day("2026-03-07"), day("2026-03-08")], date(2026, 3, 8)),
        ("decimal(18,2)", [number("99.99"), number("100.00")], Decimal(100)),
        ("varchar(40)", texts_of("2026-03-08 07:29:59.999", "2026-03-08T07:30:00"), datetime(2026, 3, 8, 7, 30)),
        (
            "varchar(40)",
            texts_of("2026-03-08 12:59:59+05:30", "2026-03-08 07:30:00Z"),
            datetime(2026, 3, 8, 7, 30, tzinfo=UTC),
        ),
    ],
)
def test_cutoff_conditions(bench, sql_type, stored, cutoff):
    relation = bench.create({"v": nullable(sql_type)}, [(stored[0],), (stored[1],), (NULL,)])
    column = Column("v", DIALECT.parse_type(sql_type))
    count = f"SELECT COUNT(*) AS n FROM {relation.table[0]} WHERE "
    assert bench.rows(count + DIALECT.before(column, cutoff)) == [(2,)]  # the earlier one and NULL
    assert bench.rows(count + DIALECT.since(column, cutoff)) == [(1,)]


def test_zero_dates_in_columns_that_cant_be_null(bench):
    """ "c IS NULL" in a WHERE clause is true for them, which must not turn their text into NULL."""
    columns = {"d": "date NOT NULL", "t": "datetime NOT NULL"}
    relation = bench.create(columns, [(failed("0000-00-00"), failed("0000-00-00 00:00:00"))])
    fields = [field("date", How(Family.DATE), "d"), field("datetime", How(Family.TIMESTAMP), "t")]
    texts = ["?0000-00-00", "?0000-00-00 00:00:00"]
    key_hash = reference.sha256(reference.SEPARATOR.join(texts), "utf-8")
    assert bench.rows(DIALECT.values_query(relation, [], fields, [key_hash])) == [(key_hash, *texts)]


@pytest.mark.parametrize("count", [2, 100, 300])
def test_wide_rows(bench, count):
    # latin1, because 300 such columns of utf8mb4 are too wide for a row.
    columns = {f"c{i}": "varchar(10) character set latin1 NULL" for i in range(count)}
    row = tuple(NULL if i % 7 == 0 else text(f"{i}".ljust(10, "x")) for i in range(count))
    fields = [field("varchar(10)", How(Family.TEXT), name) for name in columns]
    relation = bench.create(columns, [row])
    wanted = reference.row_hash([value for _, value in row], [f.how for f in fields], "utf-8")
    assert [r for _, r, _ in bench.rows(DIALECT.hashes_query(relation, fields[1:2], fields, 1, [0]))] == [wanted]


# Quotes, spaces, capitals, non-ASCII letters, and what the queries call their own columns and tables.
NAMES = ["a`b", "a'b", 'a"b', "a\\b", "a b.c", "select", "Gr\u00f6\u00dfe", "\u5217", "a]b", "100%", "a?b"]
NAMES += ["h", "v", "t", "w", "b", "q", "e", "kh", "rh", "c0", "m0", "bucket", "part", "row_count", "in_window"]


def test_hostile_and_own_names(bench):
    columns = {name: "varchar(20) NULL" for name in NAMES}
    relation = bench.create(columns, [tuple(text(name) for name in NAMES)])
    relation = Relation(table=relation.table, filter="h = 'h' AND v = 'v'")
    fields = [field("varchar(20)", How(Family.TEXT), name) for name in NAMES]
    hows = [f.how for f in fields]
    key_hash = reference.row_hash(NAMES[:1], hows[:1], "utf-8")
    row_hash = reference.row_hash(NAMES, hows, "utf-8")
    window = "kh = 'kh' AND bucket = 'bucket'"
    buckets = DIALECT.buckets_query(relation, fields[:1], fields, 1, window)
    hashes = DIALECT.hashes_query(relation, fields[:1], fields, 1, [0], window)
    values = DIALECT.values_query(relation, fields[:1], fields, [key_hash])
    assert [tuple(row[:2]) for row in bench.rows(buckets)] == [(0, 1)]
    assert bench.rows(hashes) == [(key_hash, row_hash, 1)]
    assert bench.rows(values) == [(key_hash, *NAMES)]


def test_columns_of_several_character_sets(bench):
    columns = {
        "a": "varchar(20) character set latin1 collate latin1_general_cs",
        "b": "varchar(20) character set utf8mb3 collate utf8mb3_bin",
        "c": "varchar(20) character set utf8mb4 collate utf8mb4_unicode_ci",
        "d": "varchar(20) character set utf8mb4 collate utf8mb4_bin",
        "e": "char(20) character set ascii",
    }
    rows = [["\u00e9'", "\u4e2d", "\U0001f600", "\u00e9", "x"], ["ABC", "abc", "ABC ", "abc ", "a"]]
    stored = [[text(value) for value in row] for row in rows]
    relation = bench.create({name: nullable(kind) for name, kind in columns.items()}, stored)
    fields = [
        field(kind.split(" character ")[0], How(Family.TEXT, trim=name == "e"), name) for name, kind in columns.items()
    ]
    hows = [f.how for f in fields]
    for encoding in ENCODINGS:
        found = bench.rows(DIALECT.using(encoding).hashes_query(relation, fields[:2], fields, 1, [0]))
        assert sorted(found) == sorted(
            (reference.row_hash(row[:2], hows[:2], encoding), reference.row_hash(row, hows, encoding), 1)
            for row in rows
        )


def packet_size(bench: Bench) -> int:
    [(size,)] = bench.rows("SELECT @@max_allowed_packet")
    return int(size)


@pytest.mark.parametrize("sql_mode", ["", "STRICT_ALL_TABLES"])
def test_a_row_longer_than_the_packet_is_an_error(bench, sql_mode):
    """Never a row hash that leaves the value out, which would equal the hash of a row with NULL."""
    half = packet_size(bench) // 2 + 1000
    relation = Relation(query=f"SELECT 1 AS id, REPEAT('a', {half}) AS a, REPEAT('b', {half}) AS b")
    fields = [field("int", How(Family.NUMBER), "id"), *[field("longtext", How(Family.TEXT), n) for n in "ab"]]
    bench.server.execute(f"SET SESSION sql_mode = '{sql_mode}'")
    try:
        for query in (
            DIALECT.hashes_query(relation, fields[:1], fields, 1, [0]),
            DIALECT.buckets_query(relation, fields[:1], fields, 3),
            DIALECT.buckets_query(relation, [], fields, 3),
        ):
            with pytest.raises(pymysql.MySQLError, match="max_allowed_packet"):
                bench.rows(query)
    finally:
        bench.server.execute("SET SESSION sql_mode = DEFAULT")


@pytest.mark.parametrize("case", ["binary", "utf-16le"])
def test_one_long_value_is_right_or_an_error(bench, case):
    """HEX doubles a value and UTF-16 can too. A server may refuse the result, but must not leave it out."""
    size = packet_size(bench) // 2 + 1000
    if case == "binary":
        relation = Relation(query=f"SELECT REPEAT(X'AB', {size}) AS v")
        fields, stored, encoding = [field("longblob", How(Family.BINARY))], b"\xab" * size, "utf-8"
    else:
        relation = Relation(query=f"SELECT REPEAT('a', {size}) AS v")
        fields, stored, encoding = [field("longtext", How(Family.TEXT))], "a" * size, "utf-16le"
    try:
        found = bench.rows(DIALECT.using(encoding).hashes_query(relation, [], fields, 1, [0]))
    except pymysql.MySQLError as error:
        assert "max_allowed_packet" in str(error)
        return
    assert [r for _, r, _ in found] == [reference.row_hash([stored], [fields[0].how], encoding)]


def spark_value(value, kind: str) -> str:
    """A Spark constant for a Python value, written without using a dialect."""
    if value is None:
        return f"CAST(NULL AS {kind})"
    if isinstance(value, str):
        return f"CAST(X'{value.encode().hex()}' AS STRING)"
    if isinstance(value, bytes):
        return f"X'{value.hex()}'"
    if isinstance(value, datetime):
        suffix = "Z" if value.tzinfo else ""
        return f"{kind}'{value.replace(tzinfo=None).isoformat()}{suffix}'"
    if isinstance(value, time):
        value = f"{value.isoformat()}"
        return f"'{value}'"
    return f"CAST('{value!r}' AS {kind})" if isinstance(value, float) else f"CAST('{value}' AS {kind})"


# The MySQL table of COLUMNS as a load would write it to a lakehouse, where a time of day is text.
SPARK_TYPES = {
    "id": "BIGINT",
    "amount": "DECIMAL(18,2)",
    "ratio": "DOUBLE",
    "approx": "DOUBLE",
    "name": "STRING",
    "code": "STRING",
    "born": "DATE",
    "seen": "TIMESTAMP_NTZ",
    "stamped": "TIMESTAMP",
    "at": "STRING",
    "flag": "BOOLEAN",
    "blob": "BINARY",
    "typed_number": "STRING",
    "typed_moment": "STRING",
}


@pytest.fixture(scope="module")
def spark_session(request):
    try:
        return request.getfixturevalue("spark")
    except pytest.FixtureLookupError:
        pytest.skip("there is no Spark session here")


@pytest.fixture(scope="module")
def spark_side(spark_session):
    from dqparity.dialects import SparkSql

    dialect = SparkSql().using("utf-8")
    values = ", ".join(
        "(" + ", ".join(spark_value(v, kind) for v, kind in zip(row, SPARK_TYPES.values(), strict=True)) + ")"
        for row in STORED
    )
    view = f"lpmy_{uuid.uuid4().hex}"
    names = ", ".join(dialect.quote(name) for name in SPARK_TYPES)
    spark_session.sql(f"SELECT * FROM VALUES {values} AS t({names})").createOrReplaceTempView(view)
    fields = [Field(Column(name, dialect.parse_type(kind.lower())), HOWS[name]) for name, kind in SPARK_TYPES.items()]
    yield dialect, Relation(table=(view,)), fields
    spark_session.catalog.dropTempView(view)


@pytest.mark.parametrize("keys", [0, 1])
def test_mysql_and_spark_agree(bench, table, spark_session, spark_side, keys):
    dialect, view, fields = spark_side

    def spark_rows(sql: str) -> list[tuple]:
        return [tuple(row) for row in spark_session.sql(sql).collect()]

    buckets = buckets_of(bench.rows(DIALECT.buckets_query(table, FIELDS[:keys], FIELDS, BUCKETS)))
    assert buckets == buckets_of(spark_rows(dialect.buckets_query(view, fields[:keys], fields, BUCKETS)))
    hashes = sorted(bench.rows(DIALECT.hashes_query(table, FIELDS[:keys], FIELDS, BUCKETS, [1, 4])))
    assert hashes == sorted(spark_rows(dialect.hashes_query(view, fields[:keys], fields, BUCKETS, [1, 4])))
    key_hashes = [row[0] for row in hashes[:5]]
    values = sorted(bench.rows(DIALECT.values_query(table, FIELDS[:keys], FIELDS, key_hashes)))
    assert values == sorted(spark_rows(dialect.values_query(view, fields[:keys], fields, key_hashes)))
    metrics, _ = totals_wanted("utf-8")
    [found] = bench.rows(DIALECT.totals_query(table, metrics))
    by_name = {f.column.name: f for f in fields}
    spark_metrics = [Metric(m.kind, None if m.field is None else by_name[m.field.column.name]) for m in metrics]
    [other] = spark_rows(dialect.totals_query(view, spark_metrics))
    assert_totals(found, metrics, list(other))


# Text both engines convert, among it what only one of them would take if left to itself. Left out: a line break,
# a tab or a zero byte around a number or a word, which Spark trims and the reference and MySQL don't.
SHARED_TEXT = {
    "number": [
        *[v for v in UNCONVERTIBLE if v not in ("12\n", "\t12", "12\x00")],
        *["12.5", "-7", "+8", ".25", "9.", " 42 ", "1e2", "-1.5E+3", "1e999", "9" * 33],
    ],
    "boolean": [v for v in BOOLEAN_TEXT if v not in ("t\n", "yes\x00")],
    "timestamp": [*MOMENTS, *UNREADABLE_MOMENTS],
    "time": [*TIMES_OF_DAY, *UNREADABLE_TIMES],
}


@pytest.mark.parametrize("family", SHARED_TEXT)
def test_mysql_and_spark_read_the_same_text(bench, spark_session, family):
    from dqparity.dialects import SparkSql

    how = How(Family(family), scale=6 if family == "number" else 0)
    values = SHARED_TEXT[family]
    mine = column_texts(bench, "varchar(120)", texts_of(*values), how)
    dialect = SparkSql().using("utf-8")
    selected = ", ".join(f"({index}, {spark_value(value, 'STRING')})" for index, value in enumerate(values))
    query = (
        f"SELECT id, {dialect.text(Field(Column('v', dialect.parse_type('string')), how))} AS t "
        f"FROM VALUES {selected} AS t(id, v)"
    )
    other = dict(spark_session.sql(query).collect())
    differing = [(value, mine[i], other[i]) for i, value in enumerate(values) if mine[i] != other[i]]
    assert differing == []
