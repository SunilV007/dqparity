"""The data and the planted errors of the end-to-end test, shared by all databases.

A wide table is made of the column lists below. Its rows go into the database through the driver and come back from it
into Spark, with the types a Fabric Copy gives them. A planted error changes that Spark copy, one thing at a time, and
says what dqparity has to report. Columns that mean the same have the same name in every database.

`engine` is "postgres", "mysql", "mariadb" or "sqlserver".
"""

from __future__ import annotations

import json
import uuid
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from decimal import Decimal
from typing import Any

ROWS = 5000
GROUPS = 7  # grp = id % GROUPS, the first part of the two-column key
NULL_ROW = 1050  # every column but the keys is NULL
PLANTED = range(1000, 1100)  # the rows that errors are planted in: nothing else is NULL there


@dataclass(frozen=True)
class Col:
    """One column: its type in the database, its type in the Spark copy, and the value of each row."""

    name: str
    ddl: str
    spark: str
    value: Callable[[int], Any]  # what is inserted: int, str, Decimal, bytes or None
    read: str = "{c}"  # how a copy reads it, with {c} for the quoted name


# Values


def _whole(low: int, high: int) -> Callable[[int], int]:
    def value(i: int) -> int:
        if i == 1:
            return high
        if i == 2:
            return low
        return (i * 7919) % min(high, 30_000) - (min(high, 30_000) // 2 if low else 0)

    return value


def _decimal(precision: int, scale: int, spread: int, edge: Decimal | None = None) -> Callable[[int], Decimal]:
    """Values below `spread`, with all decimals used, and the largest and smallest the column holds in rows 1 and 2."""
    largest = edge if edge is not None else Decimal("9" * precision).scaleb(-scale)
    step = 10**scale

    def value(i: int) -> Decimal:
        if i == 1:
            return largest
        if i == 2:
            return -largest
        units = (i * 7_777_777_777_777_777_777_777_777_773) % (spread * step)
        return Decimal(f"{-units if i % 5 == 0 else units}e-{scale}")

    return value


def _double(i: int) -> str:
    edges = {1: "1e300", 2: "-1e300", 3: "1e-300", 4: "0", 5: "123456789012.34", 6: "9007199254740993"}
    return edges.get(i) or repr((i - 2500) / 7)


def _real(i: int) -> str:
    edges = {1: "3e38", 2: "-3e38", 3: "1.5e-30", 4: "0", 5: "16777216"}
    return edges.get(i) or repr((i - 2500) * 0.25)


def _day(i: int, first: str) -> str:
    edges = {1: "9999-12-31", 2: first, 3: "1899-12-31", 4: "1969-12-31", 5: "2000-02-29"}
    return edges.get(i) or (datetime(1890, 1, 1) + timedelta(days=(i * 37) % 60_000)).date().isoformat()


def _moment(i: int) -> datetime:
    return datetime(1990, 1, 1) + timedelta(seconds=i * 254_321 % 1_500_000_000, microseconds=(i * 100_003) % 10**6)


def _clock(first: str, digits: int = 6) -> Callable[[int], str]:
    def value(i: int) -> str:
        edges = {1: "9999-12-31 23:59:59.999999", 2: first, 3: "1899-12-31 23:59:59.5", 4: "1969-12-31 23:59:59.999999"}
        text = edges.get(i) or _moment(i).strftime("%Y-%m-%d %H:%M:%S.%f")
        if digits == 7 and len(text) == 26 and i > 4:
            text += str(i % 10)
        return text

    return value


def _instant(first: str, last: str, offset: str) -> Callable[[int], str]:
    def value(i: int) -> str:
        edges = {1: last, 2: first}
        return (edges.get(i) or _moment(i).strftime("%Y-%m-%d %H:%M:%S.%f")) + offset

    return value


def _tod(i: int) -> str:
    edges = {1: "23:59:59.999999", 2: "00:00:00"}
    return edges.get(i) or _moment(i * 3 + 1).strftime("%H:%M:%S.%f")


_NAMES = (
    "Zoë Ångström",
    "naïve café",
    "emoji 😀👍 done",
    'He said "hi"',
    "O'Brien",
    "line one\nline two\r\nline three",
    "tab\there",
    "trailing   ",
    "  leading",
    "back\\slash % _ 100",
    "中文 テスト",
    "",
    "semi; colon -- dash",
)


def _name(i: int) -> str:
    """The planted rows have a name with everything a load can lose."""
    if i in PLANTED:
        return f"Mixed Ångström café 😀 'q' {i}  "
    return f"{_NAMES[i % len(_NAMES)]} {i}" if i % 3 else _NAMES[i % len(_NAMES)]


def _code(i: int) -> str:
    return ("AB", "cd-1", "é 2", "x'y")[i % 4] + str(i % 97)


def _notes(i: int) -> str:
    if i % 500 == 0:
        return f"long {i} " + 'word é 😀\n"q" ' * 1500
    return f"note {i}: " + "text " * (i % 30)


def _guid(i: int) -> str:
    return str(uuid.UUID(int=(i * 0x9E3779B97F4A7C15F39CC0605CEDC835) % 2**128, version=4))


def _bytes(i: int) -> bytes:
    if i % 101 == 0:
        return b""
    return bytes([0, 255, i % 256, (i // 256) % 256]) + bytes(range(i % 20))


def _document(i: int) -> str:
    return json.dumps({"id": i, "tags": ["a", "é 😀", 'q"uote'], "n": i / 8, "none": None}, ensure_ascii=False)


def _state(i: int) -> str:
    return ("new", "paid", "sent", "Zoë")[i % 4]


# Columns


def columns(engine: str) -> list[Col]:
    """The wide table of one database: every type it commonly has in business tables. The key is (id)."""
    if engine == "postgres":
        return _postgres()
    if engine == "sqlserver":
        return _sqlserver()
    return _mysql(engine)


def _common(
    types: dict[str, str], first_day: str, reads: dict[str, str], clock_digits: int = 6, instant: Any = None
) -> list[Col]:
    """The columns every database has, each with its own type there."""
    instant = instant or _instant("0001-01-02 00:00:00", "9999-12-30 23:59:59.999999", "+00:00")
    shared: list[tuple[str, str, Callable[[int], Any]]] = [
        ("small_no", "smallint", _whole(-(2**15), 2**15 - 1)),
        ("whole_no", "int", _whole(-(2**31), 2**31 - 1)),
        ("big_no", "bigint", _whole(-(2**63), 2**63 - 1)),
        ("amount", "decimal(18,2)", _decimal(18, 2, 100_000)),
        ("rate", "decimal(28,10)", _decimal(28, 10, 10_000)),
        ("four", "decimal(12,4)", _decimal(12, 4, 10_000)),
        # Sums of 30 decimals stay below 1e8, which is all that fits in 38 digits.
        ("thirty", "decimal(38,30)", _decimal(38, 30, 100, Decimal("9999999." + "9" * 30))),
        ("real_no", "float", _real),
        ("float_no", "double", _double),
        ("flag", "boolean", lambda i: i % 3 % 2),
        ("born", "date", lambda i: _day(i, first_day)),
        ("made_at", "timestamp", _clock(f"{first_day} 00:00:00.000001", clock_digits)),
        ("seen_at", "timestamp", instant),
        ("at_time", "string", _tod),
        ("name", "string", _name),
        ("code", "string", _code),
        ("notes", "string", _notes),
        ("guid", "string", _guid),
        ("data", "binary", _bytes),
        ("doc", "string", _document),
        ("state", "string", _state),
    ]
    return [Col(name, types[name], spark, value, reads.get(name, "{c}")) for name, spark, value in shared]


def _postgres() -> list[Col]:
    types = {
        "small_no": "smallint",
        "whole_no": "integer",
        "big_no": "bigint",
        "amount": "numeric(18,2)",
        "rate": "numeric(28,10)",
        "four": "numeric(12,4)",
        "thirty": "numeric(38,30)",
        "real_no": "real",
        "float_no": "double precision",
        "flag": "boolean",
        "born": "date",
        "made_at": "timestamp(6)",
        "seen_at": "timestamptz",
        "at_time": "time(6)",
        "name": "varchar(100)",
        "code": "char(8)",
        "notes": "text",
        "guid": "uuid",
        "data": "bytea",
        "doc": "jsonb",
        "state": "{schema}.state",
    }
    reads = {
        "real_no": "{c}::float8",
        "at_time": "{c}::text",
        "guid": "{c}::text",
        "doc": "{c}::text",
        "state": "{c}::text",
    }
    cols = _common(types, "0001-01-02", reads)
    cols = [
        Col(c.name, c.ddl, c.spark, (lambda f: lambda i: bool(f(i)))(c.value), c.read) if c.name == "flag" else c
        for c in cols
    ]
    return [
        *cols,
        Col(
            "price", "money", "decimal(19,2)", _decimal(19, 2, 10_000, Decimal("92233720368547758.07")), "{c}::numeric"
        ),
        Col("raw_doc", "json", "string", _document, "{c}::text"),
    ]


def _mysql(engine: str) -> list[Col]:
    types = {
        "small_no": "smallint",
        "whole_no": "int",
        "big_no": "bigint",
        "amount": "decimal(18,2)",
        "rate": "decimal(28,10)",
        "four": "decimal(12,4)",
        "thirty": "decimal(38,30)",
        "real_no": "float",
        "float_no": "double",
        "flag": "tinyint(1)",
        "born": "date",
        "made_at": "datetime(6)",
        "seen_at": "timestamp(6)",
        "at_time": "time(6)",
        "name": "varchar(100)",
        "code": "char(8)",
        "notes": "mediumtext",
        "guid": "uuid" if engine == "mariadb" else "char(36)",
        "data": "varbinary(40)",
        "doc": "json",
        "state": "enum('new','paid','sent','Zoë')",
    }
    # A FLOAT is read as it is: the server gives every client, a load too, 6 significant digits.
    reads = {"at_time": "CAST({c} AS CHAR)", "guid": "CAST({c} AS CHAR)"}
    instant = _instant("1970-01-02 00:00:00", "2038-01-18 23:59:59.999999", "")
    return [
        *_common(types, "1000-01-01", reads, instant=instant),
        Col("tiny_no", "tinyint", "smallint", _whole(-128, 127)),
        Col("utiny", "tinyint unsigned", "smallint", _whole(0, 255)),
        Col("usmall", "smallint unsigned", "int", _whole(0, 2**16 - 1)),
        Col("medium_no", "mediumint", "int", _whole(-(2**23), 2**23 - 1)),
        Col("umedium", "mediumint unsigned", "int", _whole(0, 2**24 - 1)),
        Col("uint_no", "int unsigned", "bigint", _whole(0, 2**32 - 1)),
        Col("ubig", "bigint unsigned", "decimal(20,0)", _whole(0, 2**64 - 1)),
        Col("made_year", "year", "int", lambda i: 1901 + i % 254),
        Col("one_bit", "bit(1)", "boolean", lambda i: i % 2, "{c} + 0"),
        Col("tags", "set('a','b','c')", "string", lambda i: ("a", "a,b", "a,b,c", "")[i % 4]),
        Col("fixed_bytes", "binary(4)", "binary", lambda i: (i * 2654435761 % 2**32).to_bytes(4, "big")),
        Col("file", "blob", "binary", lambda i: _bytes(i) * 3),
    ]


def _sqlserver() -> list[Col]:
    types = {
        "small_no": "smallint",
        "whole_no": "int",
        "big_no": "bigint",
        "amount": "decimal(18,2)",
        "rate": "decimal(28,10)",
        "four": "decimal(12,4)",
        "thirty": "decimal(38,30)",
        "real_no": "real",
        "float_no": "float",
        "flag": "bit",
        "born": "date",
        "made_at": "datetime2(7)",
        "seen_at": "datetimeoffset(7)",
        "at_time": "time(7)",
        "name": "nvarchar(100)",
        "code": "nchar(8)",
        "notes": "nvarchar(max)",
        "guid": "uniqueidentifier",
        "data": "varbinary(40)",
        "doc": "nvarchar(max)",
        "state": "nvarchar(10)",
    }
    # A copy stores 6 decimals of a second and cuts the 7th.
    reads = {
        "real_no": "CAST({c} AS float)",
        "born": "CONVERT(varchar(10), {c}, 23)",
        "made_at": "CONVERT(varchar(26), {c}, 121)",
        "seen_at": "CONVERT(varchar(26), CAST(SWITCHOFFSET({c}, '+00:00') AS datetime2(7)), 121)",
        "at_time": "CONVERT(varchar(15), {c})",
        "guid": "CONVERT(varchar(36), {c})",
    }
    return [
        *_common(types, "0001-01-02", reads, clock_digits=7),
        Col("tiny_no", "tinyint", "smallint", _whole(0, 255)),
        Col("price", "money", "decimal(19,4)", _decimal(19, 4, 10_000, Decimal("922337203685477.5807"))),
        Col("small_price", "smallmoney", "decimal(10,4)", _decimal(10, 4, 10_000, Decimal("214748.3647"))),
        Col(
            "old_time",
            "datetime",
            "timestamp",
            lambda i: _moment(i).strftime("%Y-%m-%dT%H:%M:%S.") + f"{_moment(i).microsecond // 1000:03d}",
            "CONVERT(varchar(26), CAST({c} AS datetime2(3)), 121)",
        ),
        Col(
            "minute_time",
            "smalldatetime",
            "timestamp",
            lambda i: _moment(i).strftime("%Y-%m-%dT%H:%M:00"),
            "CONVERT(varchar(19), {c}, 120)",
        ),
        Col("plain_text", "varchar(60) COLLATE Latin1_General_100_CI_AS_SC_UTF8", "string", _name),
        Col("markup", "xml", "string", lambda i: f'<a n="{i}">é</a>', "CONVERT(nvarchar(max), {c})"),
    ]


def rows(cols: list[Col], count: int = ROWS) -> list[list[Any]]:
    """id, grp and the value of each column, with NULLs spread over every column."""
    out = []
    for i in range(1, count + 1):
        values = []
        for number, column in enumerate(cols):
            null = i == NULL_ROW or (i > 10 and i not in PLANTED and (i + number * 3) % 17 == 0)
            values.append(None if null else column.value(i))
        out.append([i, i % GROUPS, *values])
    return out


# Planted errors


@dataclass(frozen=True)
class Expect:
    """What dqparity has to report for one planted error."""

    checks: dict[str, str]  # check -> status; "rows" is always "fail" unless said otherwise
    # (kind, id, column, reason). None for a column or reason that a mismatch of this kind doesn't have.
    mismatches: tuple[tuple[str, int, str | None, str | None], ...] = ()
    says: tuple[str, ...] = ()  # text that must be in a check's message or measures


@dataclass(frozen=True)
class Plant:
    name: str
    change: Callable[[Any], Any]  # the Spark copy -> the Spark copy with the error
    expect: Expect = field(default_factory=lambda: Expect({}))


def _at(df: Any, row: int, column: str, value: Any) -> Any:
    """The copy with one value changed. `value` is a function that makes the Spark column."""
    from pyspark.sql import functions as F

    kind = df.schema[column].dataType
    changed = F.when(F.col("id") == row, value(F).cast(kind)).otherwise(F.col(column))
    return df.withColumn(column, changed)


def _sql(text: str) -> Callable[[Any], Any]:
    return lambda F: F.expr(text)


def _set(row: int, column: str, value: str) -> Callable[[Any], Any]:
    return lambda df: _at(df, row, column, _sql(value))


def one_value(name: str, column: str, row: int, value: str, reason: str, totals: str | None = None) -> Plant:
    """One value of one row changed."""
    checks = {"schema": "pass", "row_count": "pass"}
    if totals:
        checks["totals"] = totals
    return Plant(name, _set(row, column, value), Expect(checks, (("different", row, column, reason),)))


def _recast(df: Any, column: str, kind: str) -> list[str]:
    """Every column, with one of them in another type and NULL where a value doesn't fit."""
    return [f"try_cast(`{c}` AS {kind}) AS `{c}`" if c == column else f"`{c}`" for c in df.columns]


def _without(df: Any, row: int) -> Any:
    return df.filter(f"id <> {row}")


def _copy_of(df: Any, row: int, as_id: int | None = None) -> Any:
    one = df.filter(f"id = {row}")
    if as_id is not None:
        one = _at(one, row, "id", _sql(str(as_id)))
    return df.union(one)


def _swapped(df: Any, first: int, second: int, column: str) -> Any:
    """Two rows with each other's value, so that every total stays the same."""
    from pyspark.sql import functions as F

    values = {row["id"]: row[column] for row in df.filter(f"id IN ({first}, {second})").select("id", column).collect()}
    changed = (
        F.when(F.col("id") == first, F.lit(values[second]))
        .when(F.col("id") == second, F.lit(values[first]))
        .otherwise(F.col(column))
    )
    return df.withColumn(column, changed.cast(df.schema[column].dataType))


def _swap_reason(values: list[Any]) -> tuple[tuple[str, int, str, str], ...]:
    """What the two swapped amounts differ by."""
    a, b = values
    return tuple(
        ("different", row, "amount", f"{abs(a - b):,f} {'higher' if other > own else 'lower'} in target")
        for row, own, other in ((1011, a, b), (1012, b, a))
    )


def plants(engine: str) -> list[Plant]:
    """The errors to plant in the copy of one database's wide table, each alone."""
    value = {column.name: column.value for column in columns(engine)}
    clean = {"schema": "pass", "row_count": "pass"}
    gone = {"schema": "pass", "row_count": "fail", "totals": "fail"}
    return [
        Plant("missing_row", lambda df: _without(df, 1001), Expect(gone, (("missing_in_target", 1001, None, None),))),
        Plant(
            "extra_row",
            lambda df: _copy_of(df, 1002, 999_999),
            Expect(gone, (("extra_in_target", 999_999, None, None),)),
        ),
        Plant(
            "duplicate",
            lambda df: _copy_of(df, 1003),
            Expect(gone, (("duplicate_in_target", 1003, None, None),)),
        ),
        Plant(
            "missing_and_duplicate",
            lambda df: _without(_copy_of(df, 1003), 1001),
            Expect(
                {**clean, "totals": "fail"},
                (("missing_in_target", 1001, None, None), ("duplicate_in_target", 1003, None, None)),
            ),
        ),
        one_value("amount_cent", "amount", 1004, "amount + 0.01", "0.01 higher in target", "fail"),
        one_value("tenth_place", "rate", 1005, "rate + 0.0000000001", "0.0000000001 higher in target", "fail"),
        # Totals of floats allow for the order of adding, which beside values of 1e38 hides these.
        one_value("float_changed", "real_no", 1018, "real_no + 0.75", "0.75 higher in target", "pass"),
        one_value("double_changed", "float_no", 1019, "float_no + 1", "1 higher in target", "pass"),
        one_value("day_later", "born", 1006, "date_add(born, 1)", "1 day later in target"),
        one_value("shifted_05_30", "made_at", 1007, "made_at + INTERVAL '5:30' HOUR TO MINUTE", "shifted by +05:30"),
        one_value(
            "instant_shifted_05_30", "seen_at", 1007, "seen_at + INTERVAL '5:30' HOUR TO MINUTE", "shifted by +05:30"
        ),
        one_value("fraction_lost", "made_at", 1008, "date_trunc('second', made_at)", "fractions of a second lost"),
        one_value("text_cut", "name", 1009, "substring(name, 1, 7)", "cut off after 7 characters", "fail"),
        one_value("letter_case", "name", 1013, "upper(name)", "letter case differs", "pass"),
        one_value(
            "special_characters",
            "name",
            1014,
            r"regexp_replace(name, '[^\\x00-\\x7F]', '?')",
            "special characters lost",
            "fail",
        ),
        one_value("trailing_spaces", "name", 1015, "rtrim(name)", "spaces differ", "fail"),
        one_value("null_to_empty", "name", NULL_ROW, "''", "NULL in source, empty text in target", "fail"),
        one_value("null_to_zero", "whole_no", NULL_ROW, "0", "NULL in source", "fail"),
        one_value("boolean_flipped", "flag", 1016, "NOT flag", "differs", "fail"),
        one_value("one_byte", "data", 1017, "unhex(concat('01', substring(hex(data), 3)))", "differs", "pass"),
        Plant(
            "swapped_amounts",
            lambda df: _swapped(df, 1011, 1012, "amount"),
            Expect({**clean, "totals": "pass"}, _swap_reason([value["amount"](1011), value["amount"](1012)])),
        ),
        Plant(
            "dropped_column",
            lambda df: df.drop("code"),
            Expect({"schema": "fail", "row_count": "pass", "totals": "pass", "rows": "pass"}, says=("code",)),
        ),
        Plant(
            "column_too_narrow",
            # What a load into a column with 4 decimals does: it rounds, and what is too large becomes NULL.
            lambda df: df.selectExpr(*_recast(df, "rate", "decimal(16,4)")),
            Expect({"schema": "fail", "row_count": "pass", "totals": "fail"}, says=("rate", "rounded to 4 decimals")),
        ),
        *(
            [
                Plant(
                    "unsigned_in_bigint",
                    lambda df: df.selectExpr(*_recast(df, "ubig", "bigint")),
                    Expect({"schema": "fail", "row_count": "pass"}, (("different", 1, "ubig", "NULL in target"),), ()),
                )
            ]
            if engine in ("mysql", "mariadb")
            else []
        ),
    ]
