"""Spark has to give the same text and hashes as the plain Python reference."""

from __future__ import annotations

import hashlib
import math
import random
import struct
import uuid
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import pytest
import reference

from dqparity.dialects import SparkSql
from dqparity.model import Column, Family, Field, How, Metric, Relation

pytestmark = pytest.mark.spark

DIALECT = SparkSql()
ENCODINGS = ("utf-16le", "utf-8")
UTF8 = DIALECT.using("utf-8")
SESSION_ZONES = ("UTC", "America/New_York", "Asia/Kolkata")


@pytest.fixture(params=[(ansi, zone) for ansi in ("true", "false") for zone in SESSION_ZONES], ids="-".join)
def session(spark, request):
    """The session with ANSI mode and time zone set, restored afterwards."""
    keys = ("spark.sql.ansi.enabled", "spark.sql.session.timeZone")
    before = [spark.conf.get(key) for key in keys]
    for key, value in zip(keys, request.param, strict=True):
        spark.conf.set(key, value)
    yield spark
    for key, value in zip(keys, before, strict=True):
        spark.conf.set(key, value)


@pytest.fixture(params=ENCODINGS)
def dialect(request) -> SparkSql:
    """For the queries that hash or measure text, which differ with the encoding."""
    return DIALECT.using(request.param)


def sql_value(value, kind: str) -> str:
    """A Spark constant for a Python value, written without using the dialect."""
    if value is None:
        return f"CAST(NULL AS {kind})"
    if isinstance(value, str):
        text = f"CAST(X'{value.encode().hex()}' AS STRING)"
        return text if kind == "STRING" else f"CAST({text} AS {kind})"
    if isinstance(value, bytes):
        return f"X'{value.hex()}'"
    if isinstance(value, datetime):
        suffix = "" if value.tzinfo is None else "Z"
        clock = value.astimezone(UTC).replace(tzinfo=None) if suffix else value
        return f"{kind}'{clock.isoformat()}{suffix}'"
    if isinstance(value, float):
        word = {math.inf: "Infinity", -math.inf: "-Infinity"}.get(value, repr(value))
        return f"CAST('{word}' AS {kind})"
    return f"CAST('{value}' AS {kind})"


def make_view(spark, columns: dict[str, str], rows: list[tuple]) -> str:
    """A temp view with these columns (name -> type) and rows."""
    selects = ", ".join(DIALECT.quote(name) for name in columns)
    values = ", ".join(
        "(" + ", ".join(sql_value(value, kind) for value, kind in zip(row, columns.values(), strict=True)) + ")"
        for row in rows
    )
    name = f"dqparity_{uuid.uuid4().hex}"
    spark.sql(f"SELECT * FROM VALUES {values} AS t({selects})").createOrReplaceTempView(name)
    return name


def field(spark_type: str, how: How, name: str = "v") -> Field:
    return Field(Column(name, DIALECT.parse_type(spark_type.lower())), how)


def texts(spark, spark_type: str, values: list, how: How) -> list[str | None]:
    view = make_view(spark, {"id": "INT", "v": spark_type}, list(enumerate(values)))
    query = f"SELECT id, {DIALECT.text(field(spark_type, how))} AS t FROM {view}"
    found = dict(spark.sql(query).collect())
    spark.catalog.dropTempView(view)
    return [found[index] for index in range(len(values))]


def float32(value: float) -> float:
    return struct.unpack("f", struct.pack("f", value))[0]


def around(value: float) -> list[float]:
    return [math.nextafter(value, -math.inf), value, math.nextafter(value, math.inf)]


RANDOM = random.Random(20261225)
CLOCKS = [
    None,
    datetime(2026, 3, 8, 2, 30),
    datetime(2026, 3, 8, 7, 30),
    datetime(1, 1, 1),
    datetime(9999, 12, 31, 23, 59, 59, 999999),
    datetime(1969, 12, 31, 23, 59, 59, 999999),
    datetime(1970, 1, 1),
    datetime(1970, 1, 1, 0, 0, 0, 1),
    datetime(2026, 12, 24, 23, 59, 59, 999999),
]
INSTANTS = [None if clock is None else clock.replace(tzinfo=UTC) for clock in CLOCKS]
# Away from the first and last day, where reading in another zone leaves Python's range of years.
ZONED = [
    None,
    *INSTANTS[1:3],
    datetime(1, 1, 1, 12, tzinfo=UTC),
    datetime(9999, 12, 31, 12, tzinfo=UTC),
    *INSTANTS[5:],
]
DATES = [None, date(1, 1, 1), date(1582, 10, 10), date(1969, 12, 31), date(1970, 1, 1), date(9999, 12, 31)]
DOUBLES = [
    None,
    *[x for power in (-1022, -10, -3, -1, 0, 1, 2, 3, 10, 52, 53, 1023) for x in around(2.0**power)],
    -8.0,
    -0.125,
    1e300,
    -1e300,
    1.7976931348623157e308,
    0.0,
    -0.0,
    0.1,
    -0.1,
    5e-324,
    math.nan,
    math.inf,
    -math.inf,
    *[RANDOM.uniform(-1, 1) * 10.0 ** RANDOM.randint(-300, 300) for _ in range(150)],
]
FLOATS32 = [None, *[float32(x) for x in (0.1, -0.1, 1.5, 3.4e38, 1.2e-38, 16777216.0, -8.0, 0.125, 123456.789)]]
# Doubles as they might sit beside a decimal column.
MEASURES = [
    None,
    *[0.0, -0.0, 0.1, 1.005, -2.675, 123456789012.34, -9999999999.99, 1e-7, -1e-12, 5e-324, 100.0, 1e15],
    *[1e300, -1e300, math.nan, math.inf],
    *[round(RANDOM.uniform(-1e12, 1e12), 2) for _ in range(60)],
]
# Where a float as a decimal is most easily got wrong: ids and money of 16 digits, halfway values and limits.
SIX_DIGITS = [None, 0.0, 0.1, 3.14159274, 3.1415901184082, 16777216.0, -123456.789, 1e-10, 3.4028234e38]
SIX_DIGITS += [-1.17549435e-38, 1e300, 999999.6, math.nan, math.inf, -math.inf]
WIDE_FLOATS = [
    1234567890123456.0,
    9007199254740991.0,
    123456789012.34,
    12345678901234.56,
    1.0000005,
    0.07,
    1e-7,
    -0.07,
    -1234567890123456.0,
    -123456789012.34,
    1e30,
]
# Beyond what a float holds exactly, the engines may differ after the 16th digit.
LARGE_FLOATS = [1234567890123456789.0, -59092486037572090.0, 9.871243190953563e19, 6.807380336811763e27, 1e33]
STRINGS = [
    *[None, "", " ", "a", "a ", " a", "A", "\u00e9", "e\u0301", "\U0001f600", "a\U0001f468\u200d\U0001f469b"],
    *["\u4e2d\u6587", "?", "NULL", "\x1e", "\x1f", "it's", 'say "x"', "back\\slash", "tab\there", "line\nbreak"],
    "x" * 5000,
]
UNCONVERTIBLE = [None, "", " ", "N/A", "abc", "?", "1,000", "$5", "--1", "1.2.3"]


def decimals(precision: int, scale: int) -> list[Decimal | None]:
    unit = Decimal(1).scaleb(-scale)
    largest = Decimal((0, (9,) * precision, -scale))  # built exactly: arithmetic would round to 28 digits
    ones = [Decimal(1).quantize(unit), Decimal(-1).quantize(unit)]
    return [None, Decimal(0), unit, -unit, *ones, largest, largest.copy_negate()]


CASES = {
    **{
        f"decimal({p},{s})": (f"DECIMAL({p},{s})", decimals(p, s), How(Family.NUMBER, scale=s))
        for p, s in [(9, 0), (18, 2), (38, 6), (20, 7), (38, 10), (38, 18)]
    },
    "decimal at a larger scale": ("DECIMAL(18,2)", decimals(18, 2), How(Family.NUMBER, scale=9)),
    "tinyint": ("TINYINT", [None, -128, -1, 0, 127], How(Family.NUMBER)),
    "bigint": ("BIGINT", [None, -(2**63), -1, 0, 2**63 - 1], How(Family.NUMBER)),
    "int with decimals": ("INT", [None, -(2**31), 0, 2**31 - 1], How(Family.NUMBER, scale=2)),
    "boolean as number": ("BOOLEAN", [None, True, False], How(Family.NUMBER, scale=2)),
    "double as number 6": ("DOUBLE", MEASURES, How(Family.NUMBER, scale=6)),
    "double as number 10": ("DOUBLE", MEASURES, How(Family.NUMBER, scale=10)),
    "float as number": ("FLOAT", FLOATS32, How(Family.NUMBER, scale=6)),
    "16 digits as number 6": ("DOUBLE", WIDE_FLOATS, How(Family.NUMBER, scale=6)),
    "16 digits as number 0": ("DOUBLE", WIDE_FLOATS, How(Family.NUMBER)),
    "text as number": (
        "STRING",
        [*UNCONVERTIBLE, "12.5", "-7", "+8", ".25", "9.", " 42 ", "0", "123456789012345678.123456"],
        How(Family.NUMBER, scale=6),
    ),
    "text as number above 6": ("STRING", ["N/A", "0.00000001", "-3", "", None], How(Family.NUMBER, scale=8)),
    "boolean": ("BOOLEAN", [None, True, False], How(Family.BOOLEAN)),
    "text as boolean": (
        "STRING",
        [None, "", "2", "-", "maybe", "1", "0", "true", "FALSE", "Yes", "n", " t "],
        How(Family.BOOLEAN),
    ),
    "date": ("DATE", DATES, How(Family.DATE)),
    "timestamp": ("TIMESTAMP", INSTANTS, How(Family.TIMESTAMP)),
    "timestamp_ntz": ("TIMESTAMP_NTZ", CLOCKS, How(Family.TIMESTAMP)),
    "date as timestamp": ("DATE", DATES, How(Family.TIMESTAMP)),
    "text as timestamp": (
        "STRING",
        [
            *[None, "", " ", "N/A", "2026-13-01", "2026-02-30", "12:30", "03/04/2024", "2026-03-08"],
            *["2026-03-08 02:30:00", "2026-03-08T07:30:00.123456", "0001-01-01 00:00:00"],
            "9999-12-31 23:59:59.999999",
        ],
        How(Family.TIMESTAMP),
    ),
    "timestamp as time": ("TIMESTAMP", INSTANTS, How(Family.TIME)),
    "timestamp_ntz as time": ("TIMESTAMP_NTZ", CLOCKS, How(Family.TIME)),
    "text": ("STRING", STRINGS, How(Family.TEXT)),
    "varchar": ("VARCHAR(10)", [None, "", "a ", "A", "\U0001f600\u00e9", "\u4e2d\u6587"], How(Family.TEXT)),
    "trimmed text": ("STRING", [None, "", " ", "a  ", "a b ", "tab\t ", "\U0001f600 "], How(Family.TEXT, trim=True)),
    "guid": (
        "STRING",
        [None, "0F8FAD5B-D9CB-469F-A165-70867728950E", "0f8fad5b-d9cb-469f-a165-70867728950f  "],
        How(Family.GUID),
    ),
    "binary": ("BINARY", [None, b"", b"\x00", b"\x00\x00", b"\xff\x10", bytes(range(256))], How(Family.BINARY)),
    "double": ("DOUBLE", DOUBLES, How(Family.FLOAT)),
    "float": ("FLOAT", FLOATS32, How(Family.FLOAT)),
    "double to six digits": ("DOUBLE", SIX_DIGITS, How(Family.FLOAT, six_digits=True)),
    "float to six digits": ("FLOAT", FLOATS32, How(Family.FLOAT, six_digits=True)),
    "text to six digits": (
        "STRING",
        [*UNCONVERTIBLE, "0.1", "3.1415901184082", "-16777216"],
        How(Family.FLOAT, six_digits=True),
    ),
    "text as float": ("STRING", [*UNCONVERTIBLE, "0.1", "-8", "0.125", "1e300", " 2.5 "], How(Family.FLOAT)),
}


@pytest.mark.parametrize("case", CASES)
def test_text_matches_reference(session, case):
    spark_type, values, how = CASES[case]
    assert texts(session, spark_type, values, how) == [reference.comparison_text(v, how) for v in values]


@pytest.mark.parametrize("zone", SESSION_ZONES)
def test_instant_read_in_a_time_zone(session, zone):
    try:
        ZoneInfo(zone)
    except ZoneInfoNotFoundError:
        pytest.skip("Python has no time zone data here")
    how = How(Family.TIMESTAMP, time_zone=zone)
    assert texts(session, "TIMESTAMP", ZONED, how) == [reference.comparison_text(v, how) for v in ZONED]


def micros(*when: int) -> str:
    """The comparison text of a date and time."""
    return str((datetime(*when) - datetime(1970, 1, 1)) // timedelta(microseconds=1))


# (text, the date and time it stands for, in UTC when it ends in an offset).
MOMENTS = [
    ("2024-05-06 07:08:09.1234571 -08:00", (2024, 5, 6, 15, 8, 9, 123457)),
    ("2024-05-06 15:08:09.1234571 +00:00", (2024, 5, 6, 15, 8, 9, 123457)),
    ("2024-05-06 20:38:09.1234579 +05:30", (2024, 5, 6, 15, 8, 9, 123457)),
    ("2024-05-06T20:38:09.123457+0530", (2024, 5, 6, 15, 8, 9, 123457)),
    ("2024-05-06T15:08:09.123457Z", (2024, 5, 6, 15, 8, 9, 123457)),
    ("2024-05-06 15:08:09.123457 Z", (2024, 5, 6, 15, 8, 9, 123457)),
    ("  2024-05-06 07:08:09.1234571 -08:00   ", (2024, 5, 6, 15, 8, 9, 123457)),
    ("2024-05-06 07:08:09.1234571 -07:00", (2024, 5, 6, 14, 8, 9, 123457)),
    ("2024-05-06 07:08:09.1234571", (2024, 5, 6, 7, 8, 9, 123457)),
    ("2024-05-06T07:08:09", (2024, 5, 6, 7, 8, 9)),
    ("2024-05-06 07:08   ", (2024, 5, 6, 7, 8)),
    ("2024-05-06T07:08", (2024, 5, 6, 7, 8)),
    ("2024-05-06", (2024, 5, 6)),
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
    *[
        "0000-12-15 04:45:51",
        "0000-04-30",
        "2024-5-6 07:08:09",
        "2024-02-30 07:08:09 Z",
        "2024-05-06 07:08:09\n",
        "2024-05-06\t07:08:09",
    ],
    # Instants outside the years 1 to 9999, which SQL Server can't hold.
    *["9999-12-31 23:59:59 -08:00", "0001-01-01 00:00:00 +01:00"],
]


@pytest.mark.parametrize("spark_type", ["STRING", "CHAR(45)"])
def test_text_as_timestamp_reads_an_offset_at_its_end(session, spark_type):
    values = [None, *[value for value, _ in MOMENTS], *UNREADABLE_MOMENTS]
    stored = values if spark_type == "STRING" else [None if v is None else v.ljust(45) for v in values]
    how = How(Family.TIMESTAMP)
    expected = [None, *[micros(*when) for _, when in MOMENTS]]
    expected += [f"?{value}" for value in stored[len(expected) :]]
    assert texts(session, spark_type, stored, how) == expected
    assert [reference.comparison_text(value, how) for value in stored] == expected


def test_text_as_timestamp_in_a_zone_with_a_clock_change(session):
    """In New York 2026-03-08 02:30 doesn't happen and 2026-11-01 01:30 happens twice."""
    cases = [
        ("2026-03-08 06:59:59 Z", (2026, 3, 8, 1, 59, 59)),
        ("2026-03-08 07:30:00 Z", (2026, 3, 8, 3, 30)),
        ("2026-03-08 02:30:00 -05:00", (2026, 3, 8, 3, 30)),
        ("2026-03-08 02:30:00", (2026, 3, 8, 2, 30)),
        ("2026-11-01 01:30:00 -04:00", (2026, 11, 1, 1, 30)),
        ("2026-11-01 01:30:00 -05:00", (2026, 11, 1, 1, 30)),
        ("2026-11-01 07:30:00 +00:00", (2026, 11, 1, 2, 30)),
        ("2026-11-01 01:30:00", (2026, 11, 1, 1, 30)),
        ("1969-07-01 12:00:00 Z", (1969, 7, 1, 8)),
        ("9999-12-31 23:59:59 Z", (9999, 12, 31, 18, 59, 59)),
    ]
    how = How(Family.TIMESTAMP, time_zone="America/New_York")
    values = [None, *[value for value, _ in cases], "N/A", ""]
    expected = [None, *[micros(*when) for _, when in cases], "?N/A", "?"]
    assert texts(session, "STRING", values, how) == expected
    try:
        ZoneInfo("America/New_York")
    except ZoneInfoNotFoundError:
        return
    assert [reference.comparison_text(value, how) for value in values] == expected


def test_text_from_datetimeoffset_matches_the_timestamp(session):
    """Spark 3.5 loads datetimeoffset as text, to be compared with a TIMESTAMP."""
    stored = [datetime(2024, 5, 6, 15, 8, 9, 123457, tzinfo=UTC), datetime(1969, 7, 1, 12, tzinfo=UTC), None]
    loaded = ["2024-05-06 07:08:09.1234571 -08:00", "1969-07-01 17:30:00.0000000 +05:30", None]
    for how in (How(Family.TIMESTAMP), How(Family.TIMESTAMP, time_zone="Asia/Kolkata")):
        assert texts(session, "STRING", loaded, how) == texts(session, "TIMESTAMP", stored, how)


def test_text_that_needs_an_offset(session):
    """Beside a datetimeoffset in another zone's table, text without an offset could be any of several moments."""
    values = ["2024-05-06 07:08:00 +00:00", "2024-05-06 07:08:00", "2024-05-06T07:08", "2024-05-06", "", None]
    expected = [micros(2024, 5, 6, 7, 8), *[f"?{value}" for value in values[1:-1]], None]
    how = How(Family.TIMESTAMP, needs_offset=True)
    assert texts(session, "STRING", values, how) == expected
    assert [reference.comparison_text(value, how) for value in values] == expected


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
    *["07:08:09 UTC", "1970-01-01 07:08", "T07:08", "07.08", "07:08\n"],
]


@pytest.mark.parametrize("spark_type", ["STRING", "CHAR(20)"])
def test_text_as_time(session, spark_type):
    values = [None, *[value for value, _ in TIMES_OF_DAY], *UNREADABLE_TIMES]
    stored = values if spark_type == "STRING" else [None if v is None else v.ljust(20) for v in values]
    expected = [None, *[str(number) for _, number in TIMES_OF_DAY]]
    expected += [f"?{value}" for value in stored[len(expected) :]]
    assert texts(session, spark_type, stored, How(Family.TIME)) == expected
    assert [reference.comparison_text(value, How(Family.TIME)) for value in stored] == expected


def test_long_text_as_guid_is_not_cut(spark):
    guid = "0f8fad5b-d9cb-469f-a165-70867728950e"
    values = [guid, guid + " " * 100 + "x"]
    assert texts(spark, "STRING", values, How(Family.GUID)) == values


def _rounded(places: int):
    return lambda value: None if value is None else round(value, places)


def _negligible_as_zero(limit: float):
    return lambda value: value if value is None or not 0 < abs(value) < limit else 0.0


def _time_of_day(value):
    return None if value is None else value.time()


def _six_digits(value):
    """To 6 significant digits. Text that isn't a number stays as it is."""
    try:
        return None if value is None else float(f"{float(value):.5e}")
    except ValueError:
        return value


# What a comparison is meant to tell apart, where that is less than every stored value.
_MEANING = {
    "double to six digits": _six_digits,
    "float to six digits": _six_digits,
    "text to six digits": _six_digits,
    "double": _negligible_as_zero(2.2250738585072014e-308),
    "double as number 6": _rounded(6),
    "double as number 10": _rounded(10),
    "text as boolean": lambda value: {"true": "1", "Yes": "1", " t ": "1", "FALSE": "0", "n": "0"}.get(value, value),
    "trimmed text": lambda value: None if value is None else value.rstrip(" "),
    "16 digits as number 0": _rounded(0),
    "timestamp as time": _time_of_day,
    "timestamp_ntz as time": _time_of_day,
}


@pytest.mark.parametrize("case", CASES)
def test_different_values_never_share_a_text(spark, case):
    spark_type, values, how = CASES[case]
    meaning = _MEANING.get(case, lambda value: value)
    found = texts(spark, spark_type, values, how)
    assert len(set(found)) == len({meaning(value) for value in values})


@pytest.mark.parametrize("scale", [6, 0])
def test_null_is_not_the_same_as_text_that_fails(spark, scale):
    assert texts(spark, "STRING", [None, "", "N/A"], How(Family.NUMBER, scale=scale)) == [None, "?", "?N/A"]


def row_hashes(spark, rows: list[tuple], dialect: SparkSql) -> list[str]:
    columns = {f"c{i}": "STRING" for i in range(len(rows[0]))}
    view = make_view(spark, columns, rows)
    fields = [field("STRING", How(Family.TEXT), name) for name in columns]
    query = dialect.hashes_query(Relation(table=(view,)), [], fields, 1, [0])
    return [row.row_hash for row in spark.sql(query).collect()]


@pytest.mark.parametrize(
    "rows",
    [
        [(None, "c"), ("\x1e", "c")],
        [("a\x1fb", "c"), ("a", "b\x1fc")],
    ],
    ids=["null marker as text", "separator inside text"],
)
def test_text_cannot_imitate_a_null_or_a_column_boundary(spark, dialect, rows):
    found = row_hashes(spark, rows, dialect)
    assert len(set(found)) == 2
    hows = [How(Family.TEXT)] * 2
    assert sorted(found) == sorted(reference.row_hash(row, hows, dialect.encoding) for row in rows)


@pytest.mark.parametrize("case", CASES)
def test_every_value_hashes_in_utf8(spark, case):
    spark_type, values, how = CASES[case]
    view = make_view(spark, {"v": spark_type}, [(value,) for value in values])
    query = UTF8.hashes_query(Relation(table=(view,)), [], [field(spark_type, how)], 1, [0])
    found = sorted(row.row_hash for row in spark.sql(query).collect())
    spark.catalog.dropTempView(view)
    assert found == sorted(reference.row_hash([value], [how], "utf-8") for value in values)


def test_text_that_is_not_unicode_never_matches_text_that_is(spark, dialect):
    """A Spark string can hold any bytes, such as half a surrogate pair written as if it were a character."""
    broken = "CAST(X'61EDA08062' AS STRING)"  # a, U+D800, b
    view = f"dqparity_{uuid.uuid4().hex}"
    spark.sql(f"SELECT {broken} AS v").createOrReplaceTempView(view)
    query = dialect.hashes_query(Relation(table=(view,)), [], [field("STRING", How(Family.TEXT))], 1, [0])
    [found] = [row.row_hash for row in spark.sql(query).collect()]
    # What T-SQL stores as it is, and what reaches the other encoding instead of it.
    assert found != hashlib.sha256("a\ud800b".encode("utf-16-le", "surrogatepass")).hexdigest()
    # In UTF-16 Spark's own conversion writes U+FFFD, so only there can a real U+FFFD not be told apart.
    assert (found == reference.sha256("a\ufffdb", dialect.encoding)) is (dialect.encoding == "utf-16le")


def test_time_type(spark):
    if spark.version < "4.1":
        pytest.skip("this Spark has no TIME type")
    switch = "spark.sql.timeType.enabled"
    try:
        spark.conf.set(switch, "true")
    except Exception:  # Databricks doesn't have the setting
        try:
            spark.sql("SELECT CAST('01:02:03' AS TIME(6)) AS v").collect()
        except Exception:
            pytest.skip("this Spark has no TIME type")
        switch = ""
    try:
        view = f"dqparity_{uuid.uuid4().hex}"
        spark.sql("SELECT CAST('23:59:59.999999' AS TIME(6)) AS v").createOrReplaceTempView(view)
        column_type = DIALECT.parse_type(dict(spark.table(view).dtypes)["v"])
        assert column_type.family is Family.TIME
        query = f"SELECT {DIALECT.text(Field(Column('v', column_type), How(Family.TIME)))} AS t FROM {view}"
        assert spark.sql(query).collect()[0].t == "86399999999"
    finally:
        if switch:
            spark.conf.unset(switch)


def test_literal_text_survives(session):
    for value in ["a]b", "a`b", "it's", 'a"b', "a\\b", "\\", "'", "a''b", "x\\' OR 1=1 --", "\U0001f600"]:
        assert session.sql(f"SELECT {DIALECT.literal(value)} AS v").collect()[0].v == value


def test_hostile_column_names(spark, dialect):
    names = ["a]b", "a`b", "a'b", 'a"b', "a\\b", "a b.c", "select"]
    view = make_view(spark, dict.fromkeys(names, "STRING"), [tuple(names)])
    fields = [field("STRING", How(Family.TEXT), name) for name in names]
    hows = [f.how for f in fields]
    key_hash = reference.row_hash(names[:1], hows[:1], dialect.encoding)
    query = dialect.values_query(Relation(table=(view,)), fields[:1], fields, [key_hash])
    assert [list(row) for row in spark.sql(query).collect()] == [[key_hash, *names]]


# What the queries call their own columns and tables.
OWN_NAMES = ["h", "v", "t", "w", "b", "q", "kh", "rh", "c0", "bucket", "part", "row_count", "in_window", "dqparity0"]


def test_columns_named_like_the_queries_own(spark, dialect):
    view = make_view(spark, dict.fromkeys(OWN_NAMES, "STRING"), [tuple(OWN_NAMES)])
    relation = Relation(table=(view,), filter="h = 'h' AND v = 'v'")
    fields = [field("STRING", How(Family.TEXT), name) for name in OWN_NAMES]
    hows = [f.how for f in fields]
    key_hash = reference.row_hash(OWN_NAMES[:1], hows[:1], dialect.encoding)
    row_hash = reference.row_hash(OWN_NAMES, hows, dialect.encoding)
    window = "kh = 'kh' AND dqparity0 = 'dqparity0'"

    buckets = dialect.buckets_query(relation, fields[:1], fields, 1, window)
    hashes = dialect.hashes_query(relation, fields[:1], fields, 1, [0], window)
    values = dialect.values_query(relation, fields[:1], fields, [key_hash])

    assert [tuple(row[:2]) for row in spark.sql(buckets).collect()] == [(0, 1)]
    assert [tuple(row) for row in spark.sql(hashes).collect()] == [(key_hash, row_hash, 1)]
    assert [tuple(row) for row in spark.sql(values).collect()] == [(key_hash, *OWN_NAMES)]


@pytest.mark.parametrize(
    ("spark_type", "stored", "cutoff"),
    [
        ("TIMESTAMP", INSTANTS[1:3], datetime(2026, 3, 8, 7, 30, tzinfo=UTC)),
        ("TIMESTAMP_NTZ", CLOCKS[1:3], datetime(2026, 3, 8, 7, 30)),
        ("DATE", [date(2026, 3, 7), date(2026, 3, 8)], date(2026, 3, 8)),
        ("DECIMAL(18,2)", [Decimal("99.99"), Decimal("100.00")], Decimal(100)),
        ("STRING", ["2026-03-08 07:29:59.999", "2026-03-08T07:30:00"], datetime(2026, 3, 8, 7, 30)),
        ("STRING", ["2026-03-08 12:59:59+05:30", "2026-03-08 07:30:00Z"], datetime(2026, 3, 8, 7, 30, tzinfo=UTC)),
    ],
)
def test_cutoff_conditions(session, spark_type, stored, cutoff):
    view = make_view(session, {"v": spark_type}, [(stored[0],), (stored[1],), (None,)])
    column = Column("v", DIALECT.parse_type(spark_type.lower()))
    count = f"SELECT COUNT(*) AS n FROM {view} WHERE "
    assert session.sql(count + DIALECT.before(column, cutoff)).collect()[0].n == 2  # the earlier one and NULL
    assert session.sql(count + DIALECT.since(column, cutoff)).collect()[0].n == 1


COLUMNS = {
    "id": "BIGINT",
    "amount": "DECIMAL(18,2)",
    "ratio": "DOUBLE",
    "name": "STRING",
    "born": "DATE",
    "seen": "TIMESTAMP",
    "flag": "BOOLEAN",
    "blob": "BINARY",
}
HOWS = {
    "id": How(Family.NUMBER),
    "amount": How(Family.NUMBER, scale=2),
    "ratio": How(Family.FLOAT),
    "name": How(Family.TEXT),
    "born": How(Family.DATE),
    "seen": How(Family.TIMESTAMP),
    "flag": How(Family.BOOLEAN),
    "blob": How(Family.BINARY),
}
BUCKETS = 7


def random_row(number: int) -> tuple:
    def maybe(value):
        return None if RANDOM.random() < 0.1 else value

    return (
        number,
        maybe(Decimal(RANDOM.randint(-(10**9), 10**9)).scaleb(-2)),
        maybe(RANDOM.uniform(-1e6, 1e6)),
        maybe("".join(RANDOM.choice("abc \u00e9\U0001f600'\\") for _ in range(RANDOM.randint(0, 12)))),
        maybe(date(2000, 1, 1) + timedelta(days=RANDOM.randint(-20000, 20000))),
        maybe(datetime(2026, 1, 1, tzinfo=UTC) + timedelta(microseconds=RANDOM.randint(-(10**15), 10**15))),
        maybe(RANDOM.random() < 0.5),
        maybe(RANDOM.randbytes(RANDOM.randint(0, 8))),
    )


ROWS = [random_row(number) for number in range(400)]
FIELDS = [field(kind, HOWS[name], name) for name, kind in COLUMNS.items()]


@pytest.fixture(scope="module")
def table(spark):
    return Relation(table=(make_view(spark, COLUMNS, ROWS),))


def hashed(rows: list[tuple], keys: int, encoding: str = "utf-16le") -> list[tuple[str, str]]:
    """(key_hash, row_hash) when the first `keys` columns are the key. 0 means the whole row."""
    hows = list(HOWS.values())
    result = []
    for row in rows:
        row_hash = reference.row_hash(row, hows, encoding)
        result.append((reference.row_hash(row[:keys], hows[:keys], encoding) if keys else row_hash, row_hash))
    return result


def column_of(name: str) -> list:
    index = list(COLUMNS).index(name)
    return [row[index] for row in ROWS]


def assert_totals(spark, table, dialect: SparkSql) -> None:
    by_name = {f.column.name: f for f in FIELDS}
    wanted = [("rows", None)]
    wanted += [(kind, name) for name in ("amount", "ratio") for kind in ("sum", "min", "max", "nulls")]
    wanted += [("sum", "flag"), ("nulls", "flag")]
    wanted += [(kind, name) for name in ("born", "seen") for kind in ("min", "max", "nulls")]
    wanted += [(kind, name) for name in ("name", "blob") for kind in ("length", "nulls")]
    metrics = [Metric(kind, None if name is None else by_name[name]) for kind, name in wanted]
    found = spark.sql(dialect.totals_query(table, metrics)).collect()[0]

    for (kind, name), value in zip(wanted, found, strict=True):
        if name is None:
            assert value == len(ROWS)
            continue
        stored = [v for v in column_of(name) if v is not None]
        if name in ("born", "seen"):
            stored = [int(reference.comparison_text(v, HOWS[name])) for v in stored]
        if kind == "nulls":
            expected = len(ROWS) - len(stored)
        elif kind == "length":
            unit = 2 if dialect.encoding == "utf-16le" else 1
            expected = sum(len(v.encode(dialect.encoding)) // unit if name == "name" else len(v) for v in stored)
        else:
            expected = {"sum": sum, "min": min, "max": max}[kind](stored)
        if name == "ratio" and kind == "sum":
            assert value == pytest.approx(expected, rel=1e-9)
        else:
            assert value == expected, (kind, name)


def test_totals_query(session, table):
    assert_totals(session, table, DIALECT)


def test_totals_count_nulls_on_the_column_itself(spark):
    view = make_view(spark, {"v": "STRING"}, [(None,), ("abc",), ("",), ("5",)])
    number = field("STRING", How(Family.NUMBER))
    query = DIALECT.totals_query(Relation(table=(view,)), [Metric("nulls", number), Metric("sum", number)])
    assert list(spark.sql(query).collect()[0]) == [1, 5]


@pytest.mark.parametrize("keys", [0, 1, 2])
def test_buckets_query(session, table, keys):
    assert_buckets(session, table, keys, DIALECT)


def assert_buckets(spark, table, keys: int, dialect: SparkSql) -> None:
    query = dialect.buckets_query(table, FIELDS[:keys], FIELDS, BUCKETS)
    found = {bucket: (rows, int(total)) for bucket, rows, total in spark.sql(query).collect()}
    assert found == reference.bucket_rows(hashed(ROWS, keys, dialect.encoding), BUCKETS)


def test_queries_survive_comments_and_work_as_derived_tables(spark, table, dialect):
    relation = Relation(query=f"SELECT * FROM {table.table[0]} -- all of it", filter="id < 300 -- some of it")
    query = dialect.buckets_query(relation, FIELDS[:1], FIELDS, BUCKETS, where="id >= 100 -- and this")
    found = {bucket: (rows, int(total)) for bucket, rows, total in spark.sql(query).collect()}
    assert found == reference.bucket_rows(hashed(ROWS[100:300], 1, dialect.encoding), BUCKETS)
    assert spark.sql(f"SELECT * FROM ({query}) x").count() == len(found)
    window = "id < 200 -- early ones"
    hashes = dialect.hashes_query(relation, FIELDS[:1], FIELDS, 1, [0], in_window=window)
    assert spark.sql(f"SELECT SUM(in_window) AS n FROM ({hashes}) x").collect()[0].n == 200


@pytest.mark.parametrize("keys", [0, 1])
def test_hashes_query(session, table, keys):
    assert_hashes(session, table, keys, DIALECT)


def assert_hashes(spark, table, keys: int, dialect: SparkSql) -> None:
    chosen = [1, 4]
    window = DIALECT.before(FIELDS[0].column, Decimal(200))
    query = dialect.hashes_query(table, FIELDS[:keys], FIELDS, BUCKETS, chosen, in_window=window)
    found = sorted(tuple(row) for row in spark.sql(query).collect())
    expected = sorted(
        (key_hash, row_hash, int(number < 200))
        for number, (key_hash, row_hash) in enumerate(hashed(ROWS, keys, dialect.encoding))
        if reference.bucket(key_hash, BUCKETS) in chosen
    )
    assert found == expected
    everything = dialect.hashes_query(table, FIELDS[:keys], FIELDS, BUCKETS, chosen)
    assert {row.in_window for row in spark.sql(everything).collect()} == {1}


@pytest.mark.parametrize("keys", [0, 1])
def test_values_query(session, table, keys):
    assert_values(session, table, keys, DIALECT)


def assert_values(spark, table, keys: int, dialect: SparkSql) -> None:
    hows = list(HOWS.values())
    picked = [3, 77, 250]
    key_hashes = [hashed(ROWS, keys, dialect.encoding)[number][0] for number in picked]
    query = dialect.values_query(table, FIELDS[:keys], FIELDS, [key_hashes[0].upper(), *key_hashes[1:]])
    found = {row.key_hash: list(row)[1:] for row in spark.sql(query).collect()}
    assert found == {
        key_hash: [reference.comparison_text(v, how) for v, how in zip(ROWS[number], hows, strict=True)]
        for number, key_hash in zip(picked, key_hashes, strict=True)
    }


@pytest.mark.parametrize("keys", [0, 1, 2])
def test_queries_over_many_rows_in_utf8(spark, table, keys):
    assert_totals(spark, table, UTF8)
    assert_buckets(spark, table, keys, UTF8)
    assert_hashes(spark, table, keys, UTF8)
    assert_values(spark, table, keys, UTF8)


COLLATED = {
    "plain": "STRING",
    "lower": "STRING COLLATE UTF8_LCASE",
    "unicode": "STRING COLLATE UNICODE",
    "trailing": "STRING COLLATE UNICODE_CI_RTRIM",
    "accents": "STRING COLLATE UNICODE_CI_AI",
}


@pytest.mark.parametrize("trim", [False, True])
def test_columns_of_several_collations(spark, dialect, trim):
    if spark.version < "4.0":
        pytest.skip("this Spark has no collations")
    collated = {name: kind for name, kind in COLLATED.items() if spark.version >= "4.1" or not kind.endswith("_RTRIM")}
    rows = [(text,) * len(collated) for text in ("ABC ", "abc ", "\u00e9\u00a0\u3000 ")]
    view = f"dqparity_{uuid.uuid4().hex}"
    selects = ", ".join(f"CAST(v AS STRING){kind.removeprefix('STRING')} AS {name}" for name, kind in collated.items())
    values = ", ".join(f"({sql_value(row[0], 'STRING')})" for row in rows)
    spark.sql(f"SELECT {selects} FROM VALUES {values} AS t(v)").createOrReplaceTempView(view)
    found_types = dict(spark.table(view).dtypes)
    assert "collate" in found_types["lower"]
    fields = [field(kind, How(Family.TEXT, trim=trim), name) for name, kind in found_types.items()]
    hows = [f.how for f in fields]
    relation = Relation(table=(view,))
    for keys in (0, 1, 2):
        expected = [
            (
                reference.row_hash(row[:keys] if keys else row, hows[:keys] if keys else hows, dialect.encoding),
                reference.row_hash(row, hows, dialect.encoding),
            )
            for row in rows
        ]
        assert len({row_hash for _, row_hash in expected}) == len(rows)  # "ABC" and "abc" stay apart
        hashes = spark.sql(dialect.hashes_query(relation, fields[1:][:keys], fields, 1, [0])).collect()
        if keys:
            expected = [
                (reference.row_hash(row[1 : 1 + keys], hows[:keys], dialect.encoding), row_hash)
                for row, (_, row_hash) in zip(rows, expected, strict=True)
            ]
        assert sorted((r.key_hash, r.row_hash) for r in hashes) == sorted(expected)
        buckets = spark.sql(dialect.buckets_query(relation, fields[1:][:keys], fields, 3)).collect()
        assert {b: (n, int(total)) for b, n, total in buckets} == reference.bucket_rows(expected, 3)
        found = spark.sql(dialect.values_query(relation, fields[1:][:keys], fields, [expected[0][0]])).collect()
        assert list(found[0])[1:] == [
            reference.comparison_text(value, how) for value, how in zip(rows[0], hows, strict=True)
        ]
    unit = 2 if dialect.encoding == "utf-16le" else 1
    metrics = [Metric(kind, f) for f in fields for kind in ("length", "nulls")]
    assert list(spark.sql(dialect.totals_query(relation, metrics)).collect()[0]) == [
        total
        for how in hows
        for total in (sum(len(reference.comparison_text(r[0], how).encode(dialect.encoding)) // unit for r in rows), 0)
    ]


def test_collated_text_compared_as_other_types(spark):
    if spark.version < "4.0":
        pytest.skip("this Spark has no collations")
    view = f"dqparity_{uuid.uuid4().hex}"
    spark.sql(
        "SELECT 'x' COLLATE UTF8_LCASE AS a, 'Y' COLLATE UNICODE AS b, 'No' COLLATE UNICODE_CI AS c"
    ).createOrReplaceTempView(view)
    hows = [How(Family.NUMBER), How(Family.TIMESTAMP), How(Family.BOOLEAN)]
    fields = [field(kind, how, name) for (name, kind), how in zip(spark.table(view).dtypes, hows, strict=True)]
    [row] = spark.sql(DIALECT.hashes_query(Relation(table=(view,)), [], fields, 1, [0])).collect()
    assert row.row_hash == reference.row_hash(["x", "Y", "No"], hows)


def test_several_hundred_columns(spark, dialect):
    names = [f"c{i}" for i in range(600)]
    row = tuple(None if i % 7 == 0 else f"value {i}" for i in range(600))
    view = make_view(spark, dict.fromkeys(names, "STRING"), [row])
    fields = [field("STRING", How(Family.TEXT), name) for name in names]
    query = dialect.hashes_query(Relation(table=(view,)), fields[1:2], fields, 1, [0])
    hows = [f.how for f in fields]
    key_hash = reference.row_hash(row[1:2], hows[1:2], dialect.encoding)
    assert [tuple(r) for r in spark.sql(query).collect()] == [
        (key_hash, reference.row_hash(row, hows, dialect.encoding), 1)
    ]


@pytest.mark.parametrize("scale", [6, 10, 18])
def test_a_decimal_stored_as_a_double_compares_equal_to_it(session, scale):
    stored = decimals_of_up_to_15_digits(scale)
    how = How(Family.NUMBER, scale=scale)
    as_double = texts(session, "DOUBLE", [float(value) for value in stored], how)
    assert as_double == texts(session, "DECIMAL(38,18)", stored, how)


@pytest.mark.parametrize("scale", [0, 6])
def test_a_16_digit_id_stored_as_a_double_compares_equal_to_it(session, scale):
    ids = [RANDOM.randrange(10**15, 2**53) for _ in range(500)]
    how = How(Family.NUMBER, scale=scale)
    assert texts(session, "DOUBLE", [float(i) for i in ids], how) == texts(session, "BIGINT", ids, how)


@pytest.mark.parametrize("scale", [0, 6])
def test_large_doubles_as_numbers_agree_to_16_digits(session, scale):
    values = [value for value in LARGE_FLOATS if abs(value) < 10 ** (38 - scale)]
    found = texts(session, "DOUBLE", values, How(Family.NUMBER, scale=scale))
    assert [float(Decimal(text)) for text in found] == pytest.approx(values, rel=5e-16)


def test_a_double_too_large_for_the_decimal_keeps_its_bits(session):
    values = [1e33, -1e300]
    found = texts(session, "DOUBLE", values, How(Family.NUMBER, scale=6))
    assert found == ["?" + reference.float_bits(value) for value in values]


def test_random_doubles_as_numbers(spark):
    values = [RANDOM.uniform(-1, 1) * 10.0 ** RANDOM.randint(-12, 9) for _ in range(1000)]
    for scale in (6, 12):
        how = How(Family.NUMBER, scale=scale)
        assert texts(spark, "DOUBLE", values, how) == [reference.comparison_text(v, how) for v in values]


def test_random_doubles_in_bulk(spark):
    values = [struct.unpack("d", RANDOM.randbytes(8))[0] for _ in range(2000)]
    values = [value for value in values if math.isfinite(value)]
    how = How(Family.FLOAT)
    assert texts(spark, "DOUBLE", values, how) == [reference.comparison_text(v, how) for v in values]


def decimals_of_up_to_15_digits(scale: int) -> list[Decimal]:
    """Decimals a float holds well enough to give them back."""
    found = []
    for _ in range(300):
        digits = RANDOM.randint(1, 15)
        places = RANDOM.randint(max(0, digits - 12), scale)
        found.append(Decimal(RANDOM.randint(-(10**digits) + 1, 10**digits - 1)).scaleb(-places))
    return found
