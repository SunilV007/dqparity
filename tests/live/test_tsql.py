"""SQL Server has to give the same text and hashes as the plain Python reference.

Only session temp tables are created. The warehouse tests read derived tables of constants.
"""

from __future__ import annotations

import hashlib
import math
import random
import struct
import uuid
from dataclasses import replace
from datetime import UTC, date, datetime, time, timedelta
from decimal import Decimal
from xml.etree import ElementTree

import pytest
import reference

from dqparity.compare import normalise
from dqparity.dialects import TSql
from dqparity.model import Column, Family, Field, How, Metric, Relation

pytestmark = pytest.mark.live

DIALECT = TSql()
ENCODINGS = ("utf-16le", "utf-8")
UTF8 = DIALECT.using("utf-8")
RANDOM = random.Random(20261225)

# A value is a pair: the SQL constant that stores it, and what Python says is stored.
Value = tuple[str, object]
NULL: Value = ("NULL", None)


def text(value: str) -> Value:
    """Given as UTF-16 bytes, so that no escaping can change it."""
    return f"CAST(0x{value.encode('utf-16-le').hex()} AS nvarchar(max))", value


def number(value: str | int) -> Value:
    return f"'{value}'", Decimal(value)


def integer(value: int) -> Value:
    return str(value), value


def real(value: float) -> Value:
    return f"CAST('{value!r}' AS float)", value


def single(value: float) -> Value:
    stored = struct.unpack("f", struct.pack("f", value))[0]
    return f"CAST('{stored!r}' AS real)", stored


def day(value: str) -> Value:
    return f"'{value}'", date.fromisoformat(value)


def moment(value: str, stored: str | None = None) -> Value:
    """`stored` is what Python can hold of it: microseconds, without the seventh digit."""
    return f"'{value}'", datetime.fromisoformat(stored or value)


def clock(value: str, stored: str | None = None) -> Value:
    return f"'{value}'", time.fromisoformat(stored or value)


def binary(value: bytes) -> Value:
    return f"0x{value.hex()}", value


def guid(value: str) -> Value:
    return f"'{value}'", uuid.UUID(value)


def select_rows(columns: dict[str, str], rows: list[tuple[Value, ...]]) -> str:
    """The rows as a query of constants, cast to the column types."""
    return " UNION ALL ".join(
        "SELECT "
        + ", ".join(
            f"CAST({literal} AS {kind}) AS {DIALECT.quote(name)}"
            for (literal, _), (name, kind) in zip(row, columns.items(), strict=True)
        )
        for row in rows
    )


def temp_table(database, columns: dict[str, str], rows: list[tuple[Value, ...]]) -> Relation:
    name = f"#dqparity_{uuid.uuid4().hex}"
    definitions = ", ".join(f"{DIALECT.quote(column)} {kind} NULL" for column, kind in columns.items())
    database.execute(f"CREATE TABLE {DIALECT.quote(name)} ({definitions})")
    for start in range(0, len(rows), 100):
        database.execute(f"INSERT INTO {DIALECT.quote(name)} {select_rows(columns, rows[start : start + 100])}")
    return Relation(table=(name,))


def field(sql_type: str, how: How, name: str = "v") -> Field:
    return Field(Column(name, DIALECT.parse_type(sql_type)), how)


def texts(database, relation: Relation, sql_type: str, count: int, how: How) -> list[str | None]:
    source = DIALECT._source(relation)
    found = dict(database.rows(f"SELECT id, {DIALECT.text(field(sql_type, how))} AS t FROM {source}"))
    return [found[index] for index in range(count)]


def numbered(values: list[Value]) -> list[tuple[Value, Value]]:
    return [(integer(index), value) for index, value in enumerate(values)]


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
    *[real(RANDOM.uniform(-1, 1) * 10.0 ** RANDOM.randint(-300, 300)) for _ in range(100)],
]
MEASURES = [
    NULL,
    *[real(x) for x in (0.0, 0.1, 1.005, -2.675, 123456789012.34, -9999999999.99, 1e-7, -1e-12, 100.0, 1e15)],
    *[real(x) for x in (1000000.0, 999999.999999, 1e300, -1e300)],
    *[real(round(RANDOM.uniform(-1e12, 1e12), 2)) for _ in range(60)],
    *[real(RANDOM.uniform(-1, 1) * 10.0 ** RANDOM.randint(-8, 9)) for _ in range(150)],
]
# Where a float as a decimal is most easily got wrong: ids and money of 16 digits, halfway values and limits.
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
SINGLES = [NULL, *[single(x) for x in (0.1, -0.1, 1.5, 3.4e38, 1.2e-38, 16777216.0, -8.0, 0.125, 123456.789)]]
SIX_DIGITS = [NULL, *[real(x) for x in (0.0, 0.1, 3.14159274, 3.1415901184082, 16777216.0, -123456.789, 1e-10)]]
SIX_DIGITS += [real(x) for x in (3.4028234e38, -1.17549435e-38, 1e300, 999999.6)]
UNICODE = ["", " ", "a", "a ", " a", "A", "\u00e9", "e\u0301", "\U0001f600", "a\U0001f468\u200d\U0001f469b"]
UNICODE += ["\u4e2d\u6587", "?", "NULL", "\x1e", "\x1f", "it's", 'say "x"', "back\\slash", "tab\there", "line\nbreak"]
STRINGS = [NULL, *[text(value) for value in UNICODE]]
UNCONVERTIBLE = [NULL, *[text(v) for v in ("", " ", "N/A", "abc", "?", "1,000", "$5", "--1", "1.2.3")]]
NUMERIC_TEXT = [text(v) for v in ("12.5", "-7", "+8", ".25", "9.", " 42 ", "0", "123456789012345678.123456")]
BOOLEAN_TEXT = [NULL, *[text(v) for v in ("", "2", "-", "maybe", "1", "0", "true", "FALSE", "Yes", "n", " t ")]]
MOMENT_TEXT = [
    NULL,
    *[text(v) for v in ("", " ", "N/A", "2026-13-01", "2026-02-30", "12:30", "03/04/2024", "2026-03-08")],
    *[text(v) for v in ("2026-03-08 02:30:00", "2026-03-08T07:30:00.123456", "0001-01-01 00:00:00")],
    text("9999-12-31 23:59:59.999999"),
]
DATES = [NULL, *[day(v) for v in ("0001-01-01", "1582-10-10", "1969-12-31", "1970-01-01", "9999-12-31")]]
DATETIME2 = [
    NULL,
    moment("2026-03-08T02:30:00"),
    moment("2026-03-08T07:30:00"),
    moment("0001-01-01T00:00:00"),
    moment("9999-12-31T23:59:59.9999999", "9999-12-31T23:59:59.999999"),
    moment("1969-12-31T23:59:59.9999999", "1969-12-31T23:59:59.999999"),
    moment("1970-01-01T00:00:00.000001"),
    moment("1970-01-01T00:00:00"),
]
DATETIME = [
    NULL,
    *[moment(f"2024-05-06T07:08:09.{ms}") for ms in ("000", "003", "007", "997")],
    moment("1753-01-01T00:00:00.003"),
    moment("1969-12-31T23:59:59.997"),
    moment("9999-12-31T23:59:59.997"),
]
OFFSETS = [
    NULL,
    moment("2026-03-08T02:30:00.1234567+00:00", "2026-03-08T02:30:00.123456+00:00"),
    moment("2026-03-08T07:30:00-05:00"),
    moment("2026-03-08T07:30:00+05:30"),
    moment("1969-12-31T23:59:59.999999+14:00"),
    moment("1970-01-01T00:00:00-14:00"),
    moment("0001-01-02T00:00:00+00:00"),
    moment("9999-12-30T00:00:00+00:00"),
]
TIMES = [NULL, *[clock(v) for v in ("00:00:00", "00:00:00.000001", "12:34:56.5", "23:59:59.999999")]]
GUIDS = [NULL, *[guid(v) for v in ("0F8FAD5B-D9CB-469F-A165-70867728950E", "00000000-0000-0000-0000-000000000000")]]
BINARIES = [NULL, *[binary(v) for v in (b"", b"\x00", b"\x00\x00", b"\xff\x10", bytes(range(256)))]]


def decimals(precision: int, scale: int) -> list[Value]:
    unit = Decimal(1).scaleb(-scale)
    largest = Decimal((0, (9,) * precision, -scale))  # built exactly: arithmetic would round to 28 digits
    values = [Decimal(0), unit, -unit, largest, largest.copy_negate()]
    return [NULL, *[number(f"{value:f}") for value in values]]


def decimal_case(precision: int, scale: int, kind: str = "decimal"):
    sql_type = f"{kind}({precision},{scale})"
    return sql_type, decimals(precision, scale), How(Family.NUMBER, scale=scale)


def integers(*values: int) -> list[Value]:
    return [NULL, *[integer(value) for value in values]]


def padded(width: int, *values: str) -> list[Value]:
    return [NULL, *[(text(value)[0], value.ljust(width)) for value in values]]


MONEY = [number(v) for v in ("922337203685477.5807", "-922337203685477.5808", "0.0001", "-0.0001", "0")]
CHARS = ("", "a", "a  ", " a", "abc")

CASES = {
    **{f"decimal({p},{s})": decimal_case(p, s) for p, s in [(9, 0), (18, 2), (20, 7), (38, 6), (38, 10), (38, 18)]},
    "numeric": decimal_case(9, 2, "numeric"),
    "decimal at a larger scale": ("decimal(18,2)", decimals(18, 2), How(Family.NUMBER, scale=9)),
    "tinyint": ("tinyint", integers(0, 1, 255), How(Family.NUMBER)),
    "smallint": ("smallint", integers(-32768, 32767), How(Family.NUMBER)),
    "int": ("int", integers(-(2**31), 2**31 - 1, 0), How(Family.NUMBER)),
    "bigint": ("bigint", integers(-(2**63), -1, 0, 2**63 - 1), How(Family.NUMBER)),
    "int with decimals": ("int", integers(-(2**31), 0, 7), How(Family.NUMBER, scale=2)),
    "money": ("money", [NULL, *MONEY], How(Family.NUMBER, scale=4)),
    "smallmoney": (
        "smallmoney",
        [NULL, *[number(v) for v in ("214748.3647", "-214748.3648", "-0.0001")]],
        How(Family.NUMBER, scale=4),
    ),
    "bit as number": ("bit", integers(0, 1), How(Family.NUMBER, scale=2)),
    "float as number 6": ("float", MEASURES, How(Family.NUMBER, scale=6)),
    "float as number 10": ("float", MEASURES, How(Family.NUMBER, scale=10)),
    "real as number": ("real", SINGLES, How(Family.NUMBER, scale=6)),
    "16 digits as number 6": ("float", [real(value) for value in WIDE_FLOATS], How(Family.NUMBER, scale=6)),
    "16 digits as number 0": ("float", [real(value) for value in WIDE_FLOATS], How(Family.NUMBER)),
    "text as number": ("nvarchar(100)", [*UNCONVERTIBLE, *NUMERIC_TEXT], How(Family.NUMBER, scale=6)),
    "text as number above 6": (
        "varchar(20)",
        [NULL, text("N/A"), text("0.00000001"), text("-3"), text("")],
        How(Family.NUMBER, scale=8),
    ),
    "ntext as number": ("ntext", [NULL, text(""), text("12.5"), text("x")], How(Family.NUMBER, scale=6)),
    "bit": ("bit", integers(0, 1), How(Family.BOOLEAN)),
    "text as boolean": ("nvarchar(10)", BOOLEAN_TEXT, How(Family.BOOLEAN)),
    "date": ("date", DATES, How(Family.DATE)),
    "date as timestamp": ("date", DATES, How(Family.TIMESTAMP)),
    "datetime2": ("datetime2(7)", DATETIME2, How(Family.TIMESTAMP)),
    "datetime2(0)": ("datetime2(0)", [NULL, moment("2026-03-08T02:30:00")], How(Family.TIMESTAMP)),
    "datetime": ("datetime", DATETIME, How(Family.TIMESTAMP)),
    "smalldatetime": (
        "smalldatetime",
        [NULL, moment("1900-01-01T00:00:00"), moment("2079-06-06T23:59:00")],
        How(Family.TIMESTAMP),
    ),
    "datetimeoffset": ("datetimeoffset(7)", OFFSETS, How(Family.TIMESTAMP)),
    "text as timestamp": ("nvarchar(40)", MOMENT_TEXT, How(Family.TIMESTAMP)),
    "time": ("time(7)", TIMES, How(Family.TIME)),
    "time(0)": ("time(0)", [NULL, clock("23:59:59")], How(Family.TIME)),
    "datetime2 as time": ("datetime2(7)", DATETIME2, How(Family.TIME)),
    "datetime as time": ("datetime", DATETIME, How(Family.TIME)),
    "datetimeoffset as time": ("datetimeoffset(7)", OFFSETS, How(Family.TIME)),
    "nvarchar": ("nvarchar(50)", STRINGS, How(Family.TEXT)),
    "nvarchar(max)": ("nvarchar(max)", [*STRINGS, text("x" * 10000)], How(Family.TEXT)),
    "ntext": ("ntext", [*STRINGS, text("\u00e9" * 5000)], How(Family.TEXT)),
    "text": ("text", [NULL, text(""), text("plain  "), text("y" * 9000)], How(Family.TEXT)),
    "varchar": ("varchar(20)", [NULL, text(""), text("caf\u00e9 "), text("it's")], How(Family.TEXT)),
    "xml": ("xml", [NULL, text('<a b="1">text \u00e9</a>')], How(Family.TEXT)),
    "sysname": ("sysname", [NULL, text("name"), text("n" * 128)], How(Family.TEXT)),
    "char": ("char(5)", padded(5, *CHARS), How(Family.TEXT)),
    "char trimmed": ("char(5)", padded(5, *CHARS), How(Family.TEXT, trim=True)),
    "nchar": ("nchar(10)", padded(10, "", "\u00e9", "ab"), How(Family.TEXT)),
    "nchar trimmed": ("nchar(10)", padded(10, "", "\u00e9", "ab"), How(Family.TEXT, trim=True)),
    "uniqueidentifier": ("uniqueidentifier", GUIDS, How(Family.GUID)),
    "text as guid": (
        "nvarchar(40)",
        [NULL, text("0F8FAD5B-D9CB-469F-A165-70867728950E"), text("0f8fad5b-d9cb-469f-a165-70867728950f  ")],
        How(Family.GUID),
    ),
    "varbinary": ("varbinary(300)", BINARIES, How(Family.BINARY)),
    "varbinary(max)": ("varbinary(max)", [*BINARIES, binary(b"\xab" * 9000)], How(Family.BINARY)),
    "binary": ("binary(4)", [NULL, binary(b"\x00\x00\x00\x00"), binary(b"\x01\x02\x03\x04")], How(Family.BINARY)),
    "image": ("image", [*BINARIES, binary(b"\x07" * 9000)], How(Family.BINARY)),
    "float": ("float", DOUBLES, How(Family.FLOAT)),
    "real": ("real", SINGLES, How(Family.FLOAT)),
    "float to six digits": ("float", SIX_DIGITS, How(Family.FLOAT, six_digits=True)),
    "real to six digits": ("real", SINGLES, How(Family.FLOAT, six_digits=True)),
    "text to six digits": (
        "varchar(40)",
        [*UNCONVERTIBLE, text("0.1"), text("3.1415901184082"), text("-16777216")],
        How(Family.FLOAT, six_digits=True),
    ),
    "text as float": (
        "nvarchar(30)",
        [*UNCONVERTIBLE, *[text(v) for v in ("0.1", "-8", "0.125", "1e300", " 2.5 ")]],
        How(Family.FLOAT),
    ),
}


@pytest.fixture(params=ENCODINGS)
def dialect(request) -> TSql:
    """For the queries that hash or measure text, which differ with the encoding."""
    return DIALECT.using(request.param)


def expected(values: list[Value], how: How) -> list[str | None]:
    return [reference.comparison_text(value, how) for _, value in values]


@pytest.mark.parametrize("case", CASES)
def test_text_matches_reference(database, case):
    sql_type, values, how = CASES[case]
    relation = temp_table(database, {"id": "int", "v": sql_type}, numbered(values))
    assert texts(database, relation, sql_type, len(values), how) == expected(values, how)


def _rounded(places: int):
    return lambda value: None if value is None else round(value, places)


def _time_of_day(value):
    if value is None:
        return None
    return (value if value.tzinfo is None else value.astimezone(UTC)).time()


def _six_digits(value):
    """To 6 significant digits. Text that isn't a number stays as it is."""
    try:
        return None if value is None else float(f"{float(value):.5e}")
    except ValueError:
        return value


# What a comparison is meant to tell apart, where that is less than every stored value.
_MEANING = {
    "float to six digits": _six_digits,
    "real to six digits": _six_digits,
    "text to six digits": _six_digits,
    "float as number 6": _rounded(6),
    "float as number 10": _rounded(10),
    "text as boolean": lambda value: {"true": "1", "Yes": "1", " t ": "1", "FALSE": "0", "n": "0"}.get(value, value),
    "char trimmed": lambda value: None if value is None else value.rstrip(" "),
    "nchar trimmed": lambda value: None if value is None else value.rstrip(" "),
    "16 digits as number 0": _rounded(0),
    "datetime2 as time": _time_of_day,
    "datetime as time": _time_of_day,
    "datetimeoffset as time": _time_of_day,
}


@pytest.mark.parametrize("case", CASES)
def test_different_values_never_share_a_text(database, case):
    sql_type, values, how = CASES[case]
    relation = temp_table(database, {"id": "int", "v": sql_type}, numbered(values))
    meaning = _MEANING.get(case, lambda value: value)
    found = texts(database, relation, sql_type, len(values), how)
    assert len(set(found)) == len({meaning(value) for _, value in values})


@pytest.mark.parametrize("sql_type", [*sorted({sql_type for sql_type, _, _ in CASES.values()}), "rowversion"])
def test_parse_type_reads_what_the_server_reports(database, sql_type):
    query = DIALECT.literal(f"SELECT CAST(NULL AS {sql_type}) AS v")
    [(reported,)] = database.rows(
        f"SELECT system_type_name FROM sys.dm_exec_describe_first_result_set({query}, NULL, 0)"
    )
    found, wanted = DIALECT.parse_type(reported), DIALECT.parse_type(sql_type)
    assert found.family is wanted.family is not Family.OTHER
    assert (found.scale, found.whole_max) == (wanted.scale, wanted.whole_max)


def test_rowversion(database):
    name = f"#dqparity_{uuid.uuid4().hex}"
    database.execute(f"CREATE TABLE {DIALECT.quote(name)} (id int, v rowversion)")
    database.execute(f"INSERT INTO {DIALECT.quote(name)} (id) VALUES (0), (1)")
    stored = [value for _, value in database.rows(f"SELECT id, v FROM {DIALECT.quote(name)} ORDER BY id")]
    how = How(Family.BINARY)
    found = texts(database, Relation(table=(name,)), "timestamp", 2, how)
    assert found == [reference.comparison_text(value, how) for value in stored]


@pytest.mark.parametrize("sql_type", ["text", "ntext", "image", "xml", "nvarchar(max)"])
def test_nulls_of_large_types_are_counted(database, dialect, sql_type):
    stored = binary(b"\x01") if sql_type == "image" else text("<a/>")
    how = How(Family.BINARY if sql_type == "image" else Family.TEXT)
    relation = temp_table(database, {"v": sql_type}, [(NULL,), (stored,), (NULL,)])
    metrics = [Metric("nulls", field(sql_type, how)), Metric("length", field(sql_type, how))]
    [(nulls, length)] = database.rows(dialect.totals_query(relation, metrics))
    assert nulls == 2
    assert length == (1 if sql_type == "image" else 4)


def compatibility_level(database) -> int:
    [(level,)] = database.rows("SELECT CAST(compatibility_level AS int) AS l FROM sys.databases WHERE name = DB_NAME()")
    return level


@pytest.mark.parametrize("scale", [6, 10, 18])
def test_a_decimal_stored_as_a_float_compares_equal_to_it(database, scale):
    stored = decimals_of_up_to_15_digits(scale)
    if compatibility_level(database) < 130:  # T-SQL keeps 17 decimals of a float there
        stored = [value for value in stored if -value.normalize().as_tuple().exponent <= 17]
    rows = [(integer(i), real(float(value)), number(f"{value:f}")) for i, value in enumerate(stored)]
    relation = temp_table(database, {"id": "int", "f": "float", "d": "decimal(38,18)"}, rows)
    how = How(Family.NUMBER, scale=scale)
    source = DIALECT._source(relation)
    f, d = DIALECT.text(field("float", how, "f")), DIALECT.text(field("decimal(38,18)", how, "d"))
    assert database.rows(f"SELECT COUNT(*) AS n FROM {source} WHERE {f} <> {d}") == [(0,)]


@pytest.mark.parametrize("scale", [0, 6])
def test_a_16_digit_id_stored_as_a_float_compares_equal_to_it(database, scale):
    ids = [RANDOM.randrange(10**15, 2**53) for _ in range(500)]
    rows = [(integer(i), real(float(value)), integer(value)) for i, value in enumerate(ids)]
    relation = temp_table(database, {"id": "int", "f": "float", "n": "bigint"}, rows)
    how = How(Family.NUMBER, scale=scale)
    source = DIALECT._source(relation)
    f, n = DIALECT.text(field("float", how, "f")), DIALECT.text(field("bigint", how, "n"))
    assert database.rows(f"SELECT COUNT(*) AS n FROM {source} WHERE {f} <> {n}") == [(0,)]


@pytest.mark.parametrize("scale", [0, 6])
def test_large_floats_as_numbers_agree_to_16_digits(database, scale):
    values = [value for value in LARGE_FLOATS if abs(value) < 10 ** (38 - scale)]
    relation = temp_table(database, {"id": "int", "v": "float"}, numbered([real(value) for value in values]))
    found = texts(database, relation, "float", len(values), How(Family.NUMBER, scale=scale))
    assert [float(Decimal(value)) for value in found] == pytest.approx(values, rel=5e-16)


def test_random_floats_as_numbers(database):
    values = [RANDOM.uniform(-1, 1) * 10.0 ** RANDOM.randint(-12, 9) for _ in range(1000)]
    relation = temp_table(database, {"id": "int", "v": "float"}, numbered([real(v) for v in values]))
    level = compatibility_level(database)
    for scale in (6, 12):
        how = How(Family.NUMBER, scale=scale)
        found = texts(database, relation, "float", len(values), how)
        wrong = [pair for v, *pair in zip(values, found, strict=True) if pair != [reference.comparison_text(v, how)]]
        # Below level 130 a float is cut to 17 digits first, so one that needs 16 is now and then rounded twice.
        assert not wrong or (level < 130 and len(wrong) < 20), wrong[:3]


def test_a_float_too_large_for_a_decimal_is_not_null(database):
    relation = temp_table(database, {"id": "int", "v": "float"}, numbered([NULL, real(1e300)]))
    found = texts(database, relation, "float", 2, How(Family.NUMBER, scale=6))  # 1e300 doesn't fit
    assert found == [None, "?" + reference.float_bits(1e300)]


def row_hashes(database, relation: Relation, fields: list[Field], dialect: TSql = DIALECT) -> list[str]:
    query = dialect.hashes_query(relation, [], fields, 1, [0])
    return [row_hash.lower() for _, row_hash, _ in database.rows(query)]


@pytest.mark.parametrize(
    "rows",
    [
        [(None, "c"), ("\x1e", "c")],
        [("a\x1fb", "c"), ("a", "b\x1fc")],
    ],
    ids=["null marker as text", "separator inside text"],
)
def test_text_cannot_imitate_a_null_or_a_column_boundary(database, dialect, rows):
    columns = {"a": "nvarchar(10)", "b": "nvarchar(10)"}
    values = [tuple(NULL if value is None else text(value) for value in row) for row in rows]
    fields = [field(kind, How(Family.TEXT), name) for name, kind in columns.items()]
    found = row_hashes(database, temp_table(database, columns, values), fields, dialect)
    assert len(set(found)) == 2
    hows = [How(Family.TEXT)] * 2
    assert sorted(found) == sorted(reference.row_hash(row, hows, dialect.encoding) for row in rows)


def assert_row_hashes(
    database, columns: dict[str, str], rows: list[tuple[Value, ...]], how: How, dialect: TSql = DIALECT
) -> None:
    fields = [field(kind, how, name) for name, kind in columns.items()]
    found = row_hashes(database, temp_table(database, columns, rows), fields, dialect)
    hows = [how] * len(fields)
    wanted = (reference.row_hash([value for _, value in row], hows, dialect.encoding) for row in rows)
    assert sorted(found) == sorted(wanted)


@pytest.mark.parametrize("second", [1999, 2000], ids=["4000 characters", "4001 characters"])
def test_rows_at_the_concat_limit_are_not_cut(database, second):
    columns = {"a": "nvarchar(2000)", "b": f"nvarchar({second})"}
    row = (text("a" * 2000), text("b" * (second - 1) + "z"))
    fields = [field(kind, How(Family.TEXT), name) for name, kind in columns.items()]
    assert ("nvarchar(max)) AS nvarchar(max)" in DIALECT._row_text(fields)) is False
    assert ("CAST(ISNULL" in DIALECT._row_text(fields)) is (second == 2000)
    assert_row_hashes(database, columns, [row], How(Family.TEXT))


@pytest.mark.parametrize(("count", "width"), [(2, 10), (127, 10), (128, 10), (300, 10), (300, 40)])
def test_wide_rows(database, dialect, count, width):
    columns = {f"c{i}": f"nvarchar({width})" for i in range(count)}
    row = tuple(NULL if i % 7 == 0 else text(f"{i}".ljust(width, "x")) for i in range(count))
    assert_row_hashes(database, columns, [row], How(Family.TEXT), dialect)


@pytest.mark.parametrize("second", [1330, 1331], ids=["varchar(8000)", "varchar(max)"])
def test_rows_at_the_utf8_limit_are_not_cut(database, second):
    """A character of 3 bytes in UTF-8, so that varchar(8000) is as full as it gets."""
    columns = {"a": "nvarchar(1333)", "b": f"nvarchar({second})"}
    row = (text("\u4e2d" * 1333), text("\u4e2d" * (second - 1) + "z"))
    fields = [field(kind, How(Family.TEXT), name) for name, kind in columns.items()]
    assert ("AS varchar(8000))" in UTF8._row_text(fields)) is (second == 1330)
    assert_row_hashes(database, columns, [row], How(Family.TEXT), UTF8)


def test_long_converted_text_is_not_cut(database, dialect):
    """The "?" in front of text that couldn't be converted makes it one character longer than the column."""
    columns = {"a": "nvarchar(4000)", "b": "nvarchar(3999)"}
    assert_row_hashes(database, columns, [(text("a" * 4000), text("b" * 3999))], How(Family.NUMBER), dialect)


@pytest.mark.parametrize("case", CASES)
def test_every_value_hashes_in_utf8(database, case):
    sql_type, values, how = CASES[case]
    relation = temp_table(database, {"v": sql_type}, [(value,) for value in values])
    found = row_hashes(database, relation, [field(sql_type, how)], UTF8)
    assert sorted(found) == sorted(reference.row_hash([value], [how], "utf-8") for _, value in values)


def surrogates(value: str) -> Value:
    """Text that may hold half a surrogate pair, which only UTF-16 can carry."""
    return f"CAST(0x{value.encode('utf-16-le', 'surrogatepass').hex()} AS nvarchar(max))", value


# (stored, what UTF-8 makes of it)
HALVES = [
    ("\ud800", "\ufffd"),
    ("\udc00", "\ufffd"),
    ("a\ud800b", "a\ufffdb"),
    ("\udc00\ud800", "\ufffd\ufffd"),
    ("\U0001f600\ud800", "\U0001f600\ufffd"),
]


@pytest.mark.parametrize("sql_type", ["nvarchar(20)", "nvarchar(max)", "ntext"])
def test_half_a_surrogate_pair_never_matches_the_replacement_character(database, sql_type):
    relation = temp_table(database, {"v": sql_type}, [(surrogates(stored),) for stored, _ in HALVES])
    fields = [field(sql_type, How(Family.TEXT))]
    as_stored = sorted(hashlib.sha256(stored.encode("utf-16-le", "surrogatepass")).hexdigest() for stored, _ in HALVES)
    assert sorted(row_hashes(database, relation, fields)) == as_stored
    # U+FFFE, which no real text holds, keeps it apart from a real U+FFFD on the other side.
    marked = sorted(reference.sha256("\ufffe" + replaced, "utf-8") for _, replaced in HALVES)
    assert sorted(row_hashes(database, relation, fields, UTF8)) == marked


def test_utf8_joins_columns_of_several_collations(database):
    name = f"#dqparity_{uuid.uuid4().hex}"
    database.execute(
        f"CREATE TABLE {DIALECT.quote(name)} (a nvarchar(10) COLLATE Latin1_General_CS_AS, "
        "b varchar(10) COLLATE SQL_Latin1_General_CP1_CI_AS)"
    )
    database.execute(f"INSERT INTO {DIALECT.quote(name)} VALUES (N'\u00c9 \u4e2d', 'caf\u00e9')")
    fields = [field("nvarchar(10)", How(Family.TEXT), "a"), field("varchar(10)", How(Family.TEXT), "b")]
    for dialect in (DIALECT, UTF8):
        found = row_hashes(database, Relation(table=(name,)), fields, dialect)
        hows = [How(Family.TEXT)] * 2
        assert found == [reference.row_hash(["\u00c9 \u4e2d", "caf\u00e9"], hows, dialect.encoding)]


def test_hostile_names(database, dialect):
    names = ["a]b", "a`b", "a'b", 'a"b', "a\\b", "a b.c", "select"]
    columns = dict.fromkeys(names, "nvarchar(10)")
    relation = temp_table(database, columns, [tuple(text(name) for name in names)])
    fields = [field("nvarchar(10)", How(Family.TEXT), name) for name in names]
    hows = [f.how for f in fields]
    key_hash = reference.row_hash(names[:1], hows[:1], dialect.encoding)
    [(found_hash, *found)] = database.rows(dialect.values_query(relation, fields[:1], fields, [key_hash]))
    assert (found_hash.lower(), found) == (key_hash, names)


# What the queries call their own columns and tables.
OWN_NAMES = ["h", "v", "t", "w", "b", "q", "kh", "rh", "c0", "bucket", "part", "row_count", "in_window", "dqparity0"]


def test_columns_named_like_the_queries_own(database, dialect):
    stored = [tuple(text(name) for name in OWN_NAMES)]
    relation = replace(
        temp_table(database, dict.fromkeys(OWN_NAMES, "nvarchar(20)"), stored), filter="h = 'h' AND v = 'v'"
    )
    fields = [field("nvarchar(20)", How(Family.TEXT), name) for name in OWN_NAMES]
    hows = [f.how for f in fields]
    key_hash = reference.row_hash(OWN_NAMES[:1], hows[:1], dialect.encoding)
    row_hash = reference.row_hash(OWN_NAMES, hows, dialect.encoding)
    window = "kh = 'kh' AND dqparity0 = 'dqparity0'"

    buckets = dialect.buckets_query(relation, fields[:1], fields, 1, window)
    hashes = dialect.hashes_query(relation, fields[:1], fields, 1, [0], window)
    values = dialect.values_query(relation, fields[:1], fields, [key_hash])

    assert [tuple(row[:2]) for row in database.rows(buckets)] == [(0, 1)]
    assert [(k.lower(), r.lower(), flag) for k, r, flag in database.rows(hashes)] == [(key_hash, row_hash, 1)]
    assert [(k.lower(), *rest) for k, *rest in database.rows(values)] == [(key_hash, *OWN_NAMES)]


def test_literal_text_survives(database):
    for value in ["a]b", "it's", 'a"b', "a\\b", "'", "a''b", "x' OR 1=1 --", "\U0001f600"]:
        assert database.rows(f"SELECT {DIALECT.literal(value)} AS v") == [(value,)]


@pytest.mark.parametrize(
    ("sql_type", "stored", "cutoff"),
    [
        ("datetime2(7)", [moment("2026-03-08T07:29:59"), moment("2026-03-08T07:30:00")], datetime(2026, 3, 8, 7, 30)),
        ("datetime", [moment("2026-03-08T07:29:59.997"), moment("2026-03-08T07:30:00")], datetime(2026, 3, 8, 7, 30)),
        (
            "datetimeoffset(7)",
            [moment("2026-03-08T12:59:59+05:30"), moment("2026-03-08T13:00:00+05:30")],
            datetime(2026, 3, 8, 7, 30, tzinfo=UTC),
        ),
        ("date", [day("2026-03-07"), day("2026-03-08")], date(2026, 3, 8)),
        ("decimal(18,2)", [number("99.99"), number("100.00")], Decimal(100)),
        ("varchar(40)", [text("2026-03-08 07:29:59.999"), text("2026-03-08T07:30:00")], datetime(2026, 3, 8, 7, 30)),
        (
            "nvarchar(40)",
            [text("2026-03-08 12:59:59+05:30"), text("2026-03-08 07:30:00Z")],
            datetime(2026, 3, 8, 7, 30, tzinfo=UTC),
        ),
    ],
)
def test_cutoff_conditions(database, sql_type, stored, cutoff):
    relation = temp_table(database, {"v": sql_type}, [(stored[0],), (stored[1],), (NULL,)])
    column = Column("v", DIALECT.parse_type(sql_type))
    count = f"SELECT COUNT(*) AS n FROM {DIALECT._source(relation)} WHERE "
    assert database.rows(count + DIALECT.before(column, cutoff)) == [(2,)]  # the earlier one and NULL
    assert database.rows(count + DIALECT.since(column, cutoff)) == [(1,)]


COLUMNS = {
    "id": "bigint",
    "amount": "decimal(18,2)",
    "ratio": "float",
    "name": "nvarchar(40)",
    "born": "date",
    "seen": "datetime2(6)",
    "flag": "bit",
    "blob": "varbinary(8)",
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


def random_row(index: int) -> tuple[Value, ...]:
    def maybe(value: Value) -> Value:
        return NULL if RANDOM.random() < 0.1 else value

    born = date(2000, 1, 1) + timedelta(days=RANDOM.randint(-20000, 20000))
    seen = datetime(2026, 1, 1) + timedelta(microseconds=RANDOM.randint(-(10**15), 10**15))
    flag = RANDOM.random() < 0.5
    return (
        integer(index),
        maybe(number(f"{Decimal(RANDOM.randint(-(10**9), 10**9)).scaleb(-2):f}")),
        maybe(real(RANDOM.uniform(-1e6, 1e6))),
        maybe(text("".join(RANDOM.choice("abc \u00e9\U0001f600'\\") for _ in range(RANDOM.randint(0, 12))))),
        maybe(day(born.isoformat())),
        maybe(moment(seen.isoformat())),
        maybe((str(int(flag)), flag)),
        maybe(binary(RANDOM.randbytes(RANDOM.randint(0, 8)))),
    )


ROWS = [random_row(index) for index in range(400)]
STORED = [[value for _, value in row] for row in ROWS]
FIELDS = [field(kind, HOWS[name], name) for name, kind in COLUMNS.items()]


@pytest.fixture(scope="module")
def table(database):
    return temp_table(database, COLUMNS, ROWS)


def hashed(rows: list[list], keys: int, encoding: str = "utf-16le") -> list[tuple[str, str]]:
    """(key_hash, row_hash) when the first `keys` columns are the key. 0 means the whole row."""
    hows = list(HOWS.values())
    result = []
    for row in rows:
        row_hash = reference.row_hash(row, hows, encoding)
        result.append((reference.row_hash(row[:keys], hows[:keys], encoding) if keys else row_hash, row_hash))
    return result


def test_totals_query(database, table, dialect):
    by_name = {f.column.name: f for f in FIELDS}
    wanted = [("rows", None)]
    wanted += [(kind, name) for name in ("amount", "ratio") for kind in ("sum", "min", "max", "nulls")]
    wanted += [("sum", "flag"), ("nulls", "flag")]
    wanted += [(kind, name) for name in ("born", "seen") for kind in ("min", "max", "nulls")]
    wanted += [(kind, name) for name in ("name", "blob") for kind in ("length", "nulls")]
    metrics = [Metric(kind, None if name is None else by_name[name]) for kind, name in wanted]
    [found] = database.rows(dialect.totals_query(table, metrics))
    assert all(isinstance(value, str) for (kind, name), value in zip(wanted, found, strict=True)
               if name == "amount" and kind != "nulls")  # fmt: skip

    for (kind, name), metric, raw in zip(wanted, metrics, found, strict=True):
        value = normalise(raw, metric)
        if name is None:
            assert value == len(ROWS)
            continue
        index = list(COLUMNS).index(name)
        stored = [row[index] for row in STORED if row[index] is not None]
        if name in ("born", "seen"):
            stored = [int(reference.comparison_text(v, HOWS[name])) for v in stored]
        if kind == "nulls":
            expected_value = len(ROWS) - len(stored)
        elif kind == "length":
            unit = 2 if dialect.encoding == "utf-16le" else 1
            expected_value = sum(len(v.encode(dialect.encoding)) // unit if name == "name" else len(v) for v in stored)
        else:
            expected_value = {"sum": sum, "min": min, "max": max}[kind](stored)
        if name == "ratio" and kind == "sum":
            assert value == pytest.approx(expected_value, rel=1e-9)
        else:
            assert value == expected_value, (kind, name)


@pytest.mark.parametrize("keys", [0, 1, 2])
def test_buckets_query(database, table, dialect, keys):
    query = dialect.buckets_query(table, FIELDS[:keys], FIELDS, BUCKETS)
    found = {bucket: (rows, int(total)) for bucket, rows, total in database.rows(query)}
    assert found == reference.bucket_rows(hashed(STORED, keys, dialect.encoding), BUCKETS)


def test_queries_survive_comments_and_work_as_derived_tables(database, table, dialect):
    source = DIALECT._source(table)
    relation = Relation(query=f"SELECT * FROM {source} -- all of it", filter="id < 300 -- some of it")
    query = dialect.buckets_query(relation, FIELDS[:1], FIELDS, BUCKETS, where="id >= 100 -- and this")
    found = {bucket: (rows, int(total)) for bucket, rows, total in database.rows(query)}
    assert found == reference.bucket_rows(hashed(STORED[100:300], 1, dialect.encoding), BUCKETS)
    assert len(database.rows(f"SELECT * FROM ({query}) x")) == len(found)
    hashes = dialect.hashes_query(relation, FIELDS[:1], FIELDS, 1, [0], in_window="id < 200 -- early ones")
    assert database.rows(f"SELECT SUM(in_window) AS n FROM ({hashes}) x") == [(200,)]


@pytest.mark.parametrize("keys", [0, 1])
def test_hashes_query(database, table, dialect, keys):
    chosen = [1, 4]
    window = DIALECT.before(FIELDS[0].column, Decimal(200))
    query = dialect.hashes_query(table, FIELDS[:keys], FIELDS, BUCKETS, chosen, in_window=window)
    found = sorted((key_hash.lower(), row_hash.lower(), flag) for key_hash, row_hash, flag in database.rows(query))
    assert found == sorted(
        (key_hash, row_hash, int(index < 200))
        for index, (key_hash, row_hash) in enumerate(hashed(STORED, keys, dialect.encoding))
        if reference.bucket(key_hash, BUCKETS) in chosen
    )


@pytest.mark.parametrize("keys", [0, 1])
def test_values_query(database, table, dialect, keys):
    hows = list(HOWS.values())
    picked = [3, 77, 250]
    key_hashes = [hashed(STORED, keys, dialect.encoding)[index][0] for index in picked]
    query = dialect.values_query(table, FIELDS[:keys], FIELDS, key_hashes)
    found = {key_hash.lower(): values for key_hash, *values in database.rows(query)}
    assert found == {
        key_hash: [reference.comparison_text(v, how) for v, how in zip(STORED[index], hows, strict=True)]
        for index, key_hash in zip(picked, key_hashes, strict=True)
    }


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


def stored_texts(database, sql_type: str, values: list[str | None], how: How) -> list[str | None]:
    constants = [NULL if value is None else text(value) for value in values]
    relation = temp_table(database, {"id": "int", "v": sql_type}, numbered(constants))
    return texts(database, relation, sql_type, len(values), how)


def padded_to(width: int | None, values: list[str | None]) -> list[str | None]:
    return values if width is None else [None if value is None else value.ljust(width) for value in values]


TEXT_COLUMNS = [("nvarchar(60)", None), ("char(45)", 45), ("nvarchar(max)", None)]


def moment_cases(width: int | None) -> tuple[list[str | None], list[str | None]]:
    """Stored texts and the comparison texts they must give."""
    values = padded_to(width, [None, *[value for value, _ in MOMENTS], *UNREADABLE_MOMENTS])
    expected = [None, *[micros(*when) for _, when in MOMENTS]]
    return values, expected + [f"?{value}" for value in values[len(expected) :]]


def time_cases(width: int | None) -> tuple[list[str | None], list[str | None]]:
    values = padded_to(width, [None, *[value for value, _ in TIMES_OF_DAY], *UNREADABLE_TIMES])
    expected = [None, *[str(number) for _, number in TIMES_OF_DAY]]
    return values, expected + [f"?{value}" for value in values[len(expected) :]]


@pytest.mark.parametrize(("sql_type", "width"), TEXT_COLUMNS)
def test_text_as_timestamp_reads_an_offset_at_its_end(database, sql_type, width):
    values, expected = moment_cases(width)
    assert stored_texts(database, sql_type, values, How(Family.TIMESTAMP)) == expected


@pytest.mark.parametrize(("sql_type", "width"), TEXT_COLUMNS)
def test_text_as_time(database, sql_type, width):
    values, expected = time_cases(width)
    assert stored_texts(database, sql_type, values, How(Family.TIME)) == expected


def test_warehouse_text_as_timestamp_and_time(warehouse):
    for how, (values, expected) in (
        (How(Family.TIMESTAMP), moment_cases(None)),
        (How(Family.TIME), time_cases(None)),
    ):
        constants = [NULL if value is None else text(value) for value in values]
        relation = Relation(query=select_rows({"id": "int", "v": "varchar(60)"}, numbered(constants)))
        assert texts(warehouse, relation, "varchar(60)", len(values), how) == expected


def test_text_as_timestamp_in_a_zone_with_a_clock_change(database):
    """A clock reading stays as it is. An offset can't be moved to the zone, so it is reported."""
    clocks = [
        ("2026-03-08 02:30:00", (2026, 3, 8, 2, 30)),
        ("2026-11-01 01:30:00", (2026, 11, 1, 1, 30)),
        ("1969-07-01", (1969, 7, 1)),
        ("9999-12-31 23:59:59.9999999", (9999, 12, 31, 23, 59, 59, 999999)),
    ]
    offsets = ["2026-03-08 07:30:00 Z", "2026-11-01 01:30:00 -04:00", "2026-11-01 01:30:00 -0500"]
    values = [None, *[value for value, _ in clocks], *offsets, "N/A", ""]
    expected = [None, *[micros(*when) for _, when in clocks], *[f"?{value}" for value in offsets], "?N/A", "?"]
    how = How(Family.TIMESTAMP, time_zone="America/New_York")
    assert stored_texts(database, "nvarchar(40)", values, how) == expected


@pytest.mark.parametrize(
    ("sql_type", "values", "how"),
    [
        ("datetimeoffset(7)", OFFSETS, How(Family.TIMESTAMP)),
        ("datetime2(7)", DATETIME2, How(Family.TIMESTAMP)),
        ("time(7)", TIMES, How(Family.TIME)),
    ],
    ids=["datetimeoffset", "datetime2", "time"],
)
def test_a_value_written_as_text_compares_equal_to_it(database, sql_type, values, how):
    relation = temp_table(database, {"id": "int", "v": sql_type}, numbered(values))
    written = f"SELECT id, v, CONVERT(nvarchar(40), v, 121) AS w FROM {DIALECT._source(relation)}"
    query = Relation(query=written)
    value, as_text = DIALECT.text(field(sql_type, how)), DIALECT.text(field("nvarchar(40)", how, "w"))
    source = DIALECT._source(query)
    differing = f"SELECT w FROM {source} WHERE ISNULL({value}, N'') <> ISNULL({as_text}, N'')"
    assert database.rows(differing) == []


def test_long_text_as_guid_is_not_cut(database):
    guid = "0f8fad5b-d9cb-469f-a165-70867728950e"
    values = [guid, guid + " " * 100 + "x"]
    for sql_type in ("nvarchar(200)", "nvarchar(max)"):
        assert stored_texts(database, sql_type, values, How(Family.GUID)) == values


def test_text_that_needs_an_offset(database):
    values = ["2024-05-06 07:08:00 +00:00", "2024-05-06 07:08:00", "2024-05-06T07:08", "2024-05-06", "", None]
    expected = [micros(2024, 5, 6, 7, 8), *[f"?{value}" for value in values[1:-1]], None]
    assert stored_texts(database, "nvarchar(40)", values, How(Family.TIMESTAMP, needs_offset=True)) == expected


@pytest.mark.parametrize("connection", ["database", "warehouse"])
def test_thousands_of_buckets_and_hashes_can_be_chosen(request, dialect, connection):
    server = request.getfixturevalue(connection)
    columns = {"id": "bigint"}
    relation = Relation(query=select_rows(columns, [(integer(number),) for number in range(50)]))
    fields = [field("bigint", How(Family.NUMBER), "id")]
    stored = [reference.row_hash([number], [How(Family.NUMBER)], dialect.encoding) for number in range(50)]
    every_bucket = dialect.hashes_query(relation, fields, fields, 65536, range(65536))
    assert sorted(row_hash.lower() for _, row_hash, _ in server.rows(every_bucket)) == sorted(stored)
    others = [reference.sha256(f"other {number}") for number in range(4998)]
    wanted = dialect.values_query(relation, fields, fields, [*others, stored[3], stored[7]])
    assert sorted(value for _, value in server.rows(wanted)) == ["3", "7"]


def hashes_in_plan(database, sql: str) -> int:
    """How many times the server's plan calculates HASHBYTES for a row."""
    database.execute("SET SHOWPLAN_XML ON")
    try:
        [(plan,)] = database.rows(sql)
    finally:
        database.execute("SET SHOWPLAN_XML OFF")
    scalar = "{http://schemas.microsoft.com/sqlserver/2004/07/showplan}ScalarOperator"
    # The outermost expressions only: each repeats the text of the ones inside it.
    calls, waiting = 0, [ElementTree.fromstring(plan)]
    while waiting:
        element = waiting.pop()
        if element.tag == scalar and element.get("ScalarString"):
            calls += element.get("ScalarString").lower().count("hashbytes(")
        else:
            waiting += list(element)
    return calls


@pytest.mark.parametrize(("keys", "hashes"), [(0, 1), (1, 2)])
def test_the_server_calculates_each_hash_once_per_row(database, table, dialect, keys, hashes):
    key_fields = FIELDS[:keys]
    assert hashes_in_plan(database, dialect.buckets_query(table, key_fields, FIELDS, BUCKETS)) == hashes
    assert hashes_in_plan(database, dialect.hashes_query(table, key_fields, FIELDS, BUCKETS, [1, 4])) == hashes
    assert hashes_in_plan(database, dialect.values_query(table, key_fields, FIELDS, ["ab" * 32])) == 1


WAREHOUSE_CASES = [
    "bit",
    "smallint",
    "int",
    "bigint",
    "decimal(18,2)",
    "decimal(38,10)",
    "float",
    "real",
    "float as number 6",
    "text as number",
    "text as boolean",
    "text as timestamp",
    "date",
    "nvarchar",
    "char",
    "char trimmed",
    "uniqueidentifier",
    "varbinary",
]
# The warehouse stores text as varchar, in UTF-8, and date-times with at most 6 digits.
WAREHOUSE_TYPES = {
    "nvarchar": "varchar(200)",
    "text as number": "varchar(100)",
    "text as boolean": "varchar(10)",
    "text as timestamp": "varchar(40)",
}
WAREHOUSE_EXTRA = {
    "datetime2(6)": ("datetime2(6)", DATETIME2[:4] + DATETIME2[6:], How(Family.TIMESTAMP)),
    "time(6)": ("time(6)", TIMES, How(Family.TIME)),
}


@pytest.mark.parametrize("case", WAREHOUSE_CASES + list(WAREHOUSE_EXTRA))
def test_warehouse_text_matches_reference(warehouse, case):
    sql_type, values, how = WAREHOUSE_EXTRA.get(case) or CASES[case]
    sql_type = WAREHOUSE_TYPES.get(case, sql_type)
    relation = Relation(query=select_rows({"id": "int", "v": sql_type}, numbered(values)))
    assert texts(warehouse, relation, sql_type, len(values), how) == expected(values, how)


def test_warehouse_hashes(warehouse, dialect):
    columns = {**COLUMNS, "name": "varchar(160)"}
    relation = Relation(query=select_rows(columns, ROWS[:100]))
    fields = [field(kind, HOWS[name], name) for name, kind in columns.items()]
    buckets = warehouse.rows(dialect.buckets_query(relation, fields[:1], fields, BUCKETS))
    found = {bucket: (rows, int(total)) for bucket, rows, total in buckets}
    assert found == reference.bucket_rows(hashed(STORED[:100], 1, dialect.encoding), BUCKETS)


def decimals_of_up_to_15_digits(scale: int) -> list[Decimal]:
    """Decimals a float holds well enough to give them back."""
    found = []
    for _ in range(300):
        digits = RANDOM.randint(1, 15)
        places = RANDOM.randint(max(0, digits - 12), scale)
        found.append(Decimal(RANDOM.randint(-(10**digits) + 1, 10**digits - 1)).scaleb(-places))
    return found
