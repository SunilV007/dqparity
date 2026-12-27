"""The SQL the dialects write. The engines themselves are tested in tests/spark and tests/live."""

from __future__ import annotations

import re
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal

import pytest

from dqparity.dialects import Dialect, SparkSql, TSql
from dqparity.errors import DQParityError
from dqparity.model import Column, ColumnType, Family, Field, How, Metric, Relation

TSQL = TSql()
SPARK = SparkSql()
BIG = 2**63 - 1

TSQL_TYPES = {
    "tinyint": ColumnType(Family.NUMBER, "tinyint", whole_max=255),
    "SmallInt": ColumnType(Family.NUMBER, "SmallInt", whole_max=32767),
    "int": ColumnType(Family.NUMBER, "int", whole_max=2**31 - 1),
    "BIGINT": ColumnType(Family.NUMBER, "BIGINT", whole_max=BIG),
    "money": ColumnType(Family.NUMBER, "money", scale=4, whole_max=922337203685477),
    "smallmoney": ColumnType(Family.NUMBER, "smallmoney", scale=4, whole_max=214748),
    "decimal": ColumnType(Family.NUMBER, "decimal", whole_max=10**18 - 1),
    "numeric(9,2)": ColumnType(Family.NUMBER, "numeric(9,2)", scale=2, whole_max=10**7 - 1),
    "DECIMAL(38, 38)": ColumnType(Family.NUMBER, "DECIMAL(38, 38)", scale=38, whole_max=0),
    "decimal(5)": ColumnType(Family.NUMBER, "decimal(5)", whole_max=99999),
    "bit": ColumnType(Family.BOOLEAN, "bit"),
    "float": ColumnType(Family.FLOAT, "float"),
    "float(24)": ColumnType(Family.FLOAT, "float(24)"),
    "real": ColumnType(Family.FLOAT, "real"),
    "date": ColumnType(Family.DATE, "date"),
    "datetime": ColumnType(Family.TIMESTAMP, "datetime", scale=3),
    "smalldatetime": ColumnType(Family.TIMESTAMP, "smalldatetime", scale=0),
    "datetime2": ColumnType(Family.TIMESTAMP, "datetime2", scale=7),
    "datetime2(3)": ColumnType(Family.TIMESTAMP, "datetime2(3)", scale=3),
    "datetimeoffset(7)": ColumnType(Family.TIMESTAMP, "datetimeoffset(7)", scale=7, instant=True, utc_only=True),
    "time": ColumnType(Family.TIME, "time", scale=7),
    "time(0)": ColumnType(Family.TIME, "time(0)", scale=0),
    "char(5)": ColumnType(Family.TEXT, "char(5)", length=5, fixed=True),
    "nchar(10)": ColumnType(Family.TEXT, "nchar(10)", length=10, fixed=True),
    "varchar(max)": ColumnType(Family.TEXT, "varchar(max)"),
    "NVARCHAR(50)": ColumnType(Family.TEXT, "NVARCHAR(50)", length=50),
    "nvarchar": ColumnType(Family.TEXT, "nvarchar"),
    "text": ColumnType(Family.TEXT, "text"),
    "ntext": ColumnType(Family.TEXT, "ntext"),
    "xml": ColumnType(Family.TEXT, "xml"),
    "sysname": ColumnType(Family.TEXT, "sysname", length=128),
    "uniqueidentifier": ColumnType(Family.GUID, "uniqueidentifier"),
    "binary(8)": ColumnType(Family.BINARY, "binary(8)", length=8),
    "varbinary(max)": ColumnType(Family.BINARY, "varbinary(max)"),
    "image": ColumnType(Family.BINARY, "image"),
    "timestamp": ColumnType(Family.BINARY, "timestamp", length=8),
    "rowversion": ColumnType(Family.BINARY, "rowversion", length=8),
}

SPARK_TYPES = {
    "tinyint": ColumnType(Family.NUMBER, "tinyint", whole_max=127),
    "smallint": ColumnType(Family.NUMBER, "smallint", whole_max=32767),
    "int": ColumnType(Family.NUMBER, "int", whole_max=2**31 - 1),
    "bigint": ColumnType(Family.NUMBER, "bigint", whole_max=BIG),
    "decimal": ColumnType(Family.NUMBER, "decimal", whole_max=10**10 - 1),
    "Decimal(18,2)": ColumnType(Family.NUMBER, "Decimal(18,2)", scale=2, whole_max=10**16 - 1),
    "boolean": ColumnType(Family.BOOLEAN, "boolean"),
    "float": ColumnType(Family.FLOAT, "float"),
    "DOUBLE": ColumnType(Family.FLOAT, "DOUBLE"),
    "date": ColumnType(Family.DATE, "date"),
    "timestamp": ColumnType(Family.TIMESTAMP, "timestamp", scale=6, instant=True),
    "timestamp_ntz": ColumnType(Family.TIMESTAMP, "timestamp_ntz", scale=6),
    "time(6)": ColumnType(Family.TIME, "time(6)", scale=6),
    "string": ColumnType(Family.TEXT, "string"),
    "string collate UTF8_LCASE": ColumnType(Family.TEXT, "string collate UTF8_LCASE"),
    "varchar(10)": ColumnType(Family.TEXT, "varchar(10)", length=10),
    "char(3)": ColumnType(Family.TEXT, "char(3)", length=3, fixed=True),
    "binary": ColumnType(Family.BINARY, "binary"),
}


@pytest.mark.parametrize(("dialect", "types"), [(TSQL, TSQL_TYPES), (SPARK, SPARK_TYPES)], ids=["tsql", "spark"])
def test_parse_type(dialect, types):
    assert {native: dialect.parse_type(native) for native in types} == types


@pytest.mark.parametrize(
    ("dialect", "native"),
    [(TSQL, native) for native in ("sql_variant", "hierarchyid", "geography", "geometry", "json", "vector(3)", "other")]
    + [
        (SPARK, native)
        for native in ("array<int>", "map<string,int>", "struct<a:int>", "variant", "interval day", "void", "uuid")
    ],
)
def test_other_types(dialect, native):
    assert dialect.parse_type(native) == ColumnType(Family.OTHER, native)


def test_quote():
    assert TSQL.quote("a]b`c'd\"e\\f") == "[a]]b`c'd\"e\\f]"
    assert SPARK.quote("a]b`c'd\"e\\f") == "`a]b``c'd\"e\\f`"


def test_text_literals():
    assert TSQL.literal("it's a \\ test") == "N'it''s a \\ test'"
    assert SPARK.literal("it's a \\ test") == "'it\\'s a \\\\ test'"


@pytest.mark.parametrize(
    ("value", "tsql", "spark"),
    [
        (
            datetime(2026, 12, 24, 17, 45),
            "CAST('2026-12-24T17:45:00' AS datetime2(0))",
            "TIMESTAMP_NTZ'2026-12-24T17:45:00'",
        ),
        (
            datetime(2026, 12, 24, 17, 45, tzinfo=timezone(timedelta(hours=1))),
            "CAST('2026-12-24T16:45:00+00:00' AS datetimeoffset(0))",
            "TIMESTAMP'2026-12-24T16:45:00Z'",
        ),
        (date(1, 2, 3), "CAST('0001-02-03' AS date)", "DATE'0001-02-03'"),
        (Decimal("1E+3"), "1000", "1000"),
        (Decimal("-0.0000001"), "-0.0000001", "-0.0000001"),
    ],
)
def test_value_literals(value, tsql, spark):
    assert TSQL.literal(value) == tsql
    assert SPARK.literal(value) == spark


def test_cutoff_conditions():
    column = Column("a]b", TSQL.parse_type("int"))
    assert TSQL.before(column, Decimal(5)) == "([a]]b] < 5 OR [a]]b] IS NULL)"
    assert TSQL.since(column, Decimal(5)) == "[a]]b] >= 5"
    assert SPARK.since(column, Decimal(5)) == "`a]b` >= 5"


@pytest.mark.parametrize("dialect", [TSQL, SPARK])
def test_a_cutoff_on_text_compares_moments(dialect):
    column = Column("a", dialect.parse_type("varchar(40)"))
    moment = dialect.typed(Field(column, How(Family.TIMESTAMP)))
    for value, micros in [
        (datetime(1970, 1, 2), 86_400_000_000),
        (datetime(1970, 1, 2, 5, 30, tzinfo=timezone(timedelta(hours=5, minutes=30))), 86_400_000_000),
        (date(1969, 12, 31), -86_400_000_000),
    ]:
        assert dialect.before(column, value) == f"({moment} < {micros} OR {moment} IS NULL)"
        assert dialect.since(column, value) == f"{moment} >= {micros}"


def field(dialect: Dialect, native: str, how: How, name: str = "c") -> Field:
    return Field(Column(name, dialect.parse_type(native)), how)


def concat_sizes(sql: str) -> list[int]:
    """The number of arguments of every CONCAT, skipping commas in nested calls and in literals."""
    sizes: list[int] = []
    open_calls: list[list] = []  # [is CONCAT, arguments]
    for token in re.findall(r"CONCAT\(|'[^']*'|\(|\)|,", sql):
        if token in ("(", "CONCAT("):
            open_calls.append([token == "CONCAT(", 1])
        elif token == ")" and open_calls:
            is_concat, arguments = open_calls.pop()
            if is_concat:
                sizes.append(arguments)
        elif token == "," and open_calls:
            open_calls[-1][1] += 1
    return sizes


def row_text(*natives: str, how: How | None = None) -> str:
    how = how or How(Family.TEXT)
    fields = [field(TSQL, native, how, f"c{i}") for i, native in enumerate(natives)]
    query = TSQL.buckets_query(Relation(table=("t",)), [], fields, 1)
    return query[query.index("HASHBYTES") :]


@pytest.mark.parametrize("columns", [1, 2, 127, 128, 254, 600, 1024])
def test_concat_takes_2_to_254_arguments(columns):
    sql = row_text(*["int"] * columns, how=How(Family.NUMBER))
    sizes = concat_sizes(sql)
    assert all(2 <= size <= 254 for size in sizes)
    assert ("CONCAT" in sql) is (columns > 1)
    assert sql.count("NCHAR(65535)") >= columns - 1


@pytest.mark.parametrize(
    ("natives", "unlimited"),
    [
        (["nvarchar(2000)", "nvarchar(1999)"], False),  # 4000 with the separator
        (["nvarchar(2000)", "nvarchar(2000)"], True),
        (["nvarchar(4000)"], False),
        (["nvarchar(4000)", "nvarchar(1)"], True),
        (["nvarchar(max)", "nvarchar(1)"], True),
        (["varchar(8000)", "nvarchar(1)"], True),
        (["nvarchar", "nvarchar(1)"], True),  # a length that isn't known has no limit
    ],
)
def test_concat_is_unlimited_only_when_the_text_can_pass_4000(natives, unlimited):
    sql = row_text(*natives)
    assert ("CONCAT(CAST(ISNULL(" in sql) is (unlimited and len(natives) > 1)


def test_every_nested_concat_is_unlimited():
    sql = row_text(*["nvarchar(100)"] * 300)
    assert sql.count("CONCAT(") == sql.count("CONCAT(CAST(") > 1


@pytest.mark.parametrize(
    ("natives", "how", "unlimited"),
    [
        # "?" makes each text column one character longer than declared
        (["nvarchar(3000)", "nvarchar(997)"], How(Family.NUMBER), False),
        (["nvarchar(3000)", "nvarchar(998)"], How(Family.NUMBER), True),
        # two hex digits for every byte
        (["varbinary(1000)", "varbinary(999)"], How(Family.BINARY), False),
        (["varbinary(1000)", "varbinary(1000)"], How(Family.BINARY), True),
        (["varbinary(max)", "varbinary(1)"], How(Family.BINARY), True),
    ],
)
def test_bound_of_converted_values(natives, how, unlimited):
    assert ("CONCAT(CAST(" in row_text(*natives, how=how)) is unlimited


def test_text_as_guid_is_counted_at_the_length_of_its_column():
    how = How(Family.GUID)
    assert "CONCAT(CAST(" not in row_text(*["nvarchar(200)"] * 19, how=how)
    assert "CONCAT(CAST(" in row_text(*["nvarchar(200)"] * 20, how=how)
    assert "CONCAT(CAST(" in row_text("nvarchar(max)", "uniqueidentifier", how=how)
    assert "CONCAT(CAST(" not in row_text(*["uniqueidentifier"] * 108, how=how)


@pytest.mark.parametrize(("native", "cast"), [("nvarchar(200)", "nvarchar(200)"), ("varchar(max)", "nvarchar(max)")])
def test_text_as_guid_is_not_cut(native, cast):
    sql = TSQL.text(field(TSQL, native, How(Family.GUID)))
    assert sql == f"LOWER(RTRIM(CAST([c] AS {cast})))"


def test_tsql_cannot_move_an_offset_in_text_to_a_zone():
    plain = TSQL.text(field(TSQL, "nvarchar(40)", How(Family.TIMESTAMP)))
    zoned = TSQL.text(field(TSQL, "nvarchar(40)", How(Family.TIMESTAMP, time_zone="Asia/Kolkata")))
    assert "SWITCHOFFSET" in plain
    assert "datetimeoffset" not in zoned and "Asia/Kolkata" not in zoned
    assert "THEN N'?' + " in zoned


def test_tsql_chooses_buckets_by_lookup_and_hashes_with_a_join():
    """For a plain IN list, T-SQL calculates the hash again for every entry."""
    fields = [field(TSQL, "int", How(Family.NUMBER))]
    relation = Relation(table=("t",))
    buckets = TSQL.hashes_query(relation, fields, fields, 5, [1, 3])
    assert buckets.endswith("WHERE SUBSTRING(0x0001000100, CONVERT(int, SUBSTRING(kh, 1, 2)) % 5 + 1, 1) = 0x01")
    hashes = TSQL.values_query(relation, fields, fields, ["ab" * 32, "cd" * 32])
    assert hashes.endswith(f"WHERE kh IN (SELECT v FROM (VALUES (0x{'ab' * 32}), (0x{'cd' * 32})) AS w(v))")
    assert SPARK.hashes_query(relation, fields, fields, 100, [3, 57]).endswith("% 100 IN (3, 57)")


@pytest.mark.parametrize(("keys", "hashes"), [(0, 1), (1, 2)])
def test_tsql_writes_each_hash_once(keys, hashes):
    fields = [field(TSQL, "int", How(Family.NUMBER), name) for name in ("a", "b")]
    relation = Relation(table=("t",))
    assert TSQL.buckets_query(relation, fields[:keys], fields, 100).count("HASHBYTES") == hashes
    assert TSQL.hashes_query(relation, fields[:keys], fields, 100, [3]).count("HASHBYTES") == hashes
    assert TSQL.values_query(relation, fields[:keys], fields, ["ab" * 32]).count("HASHBYTES") == 1


@pytest.mark.parametrize("family", [Family.TIMESTAMP, Family.TIME])
def test_text_that_fails_as_a_time_is_marked(family):
    for dialect, marked in ((TSQL, "THEN N'?' + CAST([c] AS nvarchar(41))"), (SPARK, "THEN concat('?', `c`)")):
        native = "nvarchar(40)" if dialect is TSQL else "string"
        assert marked in dialect.text(field(dialect, native, How(family)))


@pytest.mark.parametrize("family", [Family.TIMESTAMP, Family.TIME])
def test_spark_patterns_do_not_depend_on_how_backslashes_are_read(family):
    assert "\\" not in SPARK.text(field(SPARK, "string", How(family)))


@pytest.mark.parametrize("dialect", [TSQL, SPARK], ids=["tsql", "spark"])
def test_queries_work_as_derived_tables(dialect):
    fields = [
        field(dialect, "decimal(18,2)", How(Family.NUMBER, scale=2), "a"),
        field(dialect, "float", How(Family.NUMBER, scale=6), "b"),
    ]
    relation = Relation(table=("s", "t"), filter="x > 1")
    metrics = [Metric("rows"), *(Metric(kind, fields[0]) for kind in ("sum", "min", "max", "nulls"))]
    queries = [
        dialect.totals_query(relation, metrics),
        dialect.buckets_query(relation, fields[:1], fields, 16, "y < 2"),
        dialect.hashes_query(relation, fields[:1], fields, 16, [1, 2], "y < 2"),
        dialect.values_query(relation, fields[:1], fields, ["ab" * 32]),
    ]
    for sql in queries:
        assert not re.search(r"\b(ORDER BY|WITH|OPTION)\b|;", sql)
    assert all(f" AS m{i}" in queries[0] for i in range(len(metrics)))
    assert " AS bucket" in queries[1] and " AS row_count" in queries[1] and " AS checksum" in queries[1]
    assert " AS key_hash" in queries[2] and " AS row_hash" in queries[2] and " AS in_window" in queries[2]


@pytest.mark.parametrize("dialect", [TSQL, SPARK], ids=["tsql", "spark"])
def test_filter_and_query_may_end_in_a_comment(dialect):
    relation = Relation(query="SELECT 1 AS a -- one", filter="a = 1 -- two")
    sql = dialect.totals_query(relation, [Metric("rows")], "a > 0 -- three")
    for comment in ("-- one", "-- two", "-- three"):
        assert f"{comment}\n)" in sql


def test_pinned_version():
    relation = Relation(table=("a", "b`c"), version=12)
    assert SPARK.totals_query(relation, [Metric("rows")]).endswith("FROM `a`.`b``c` VERSION AS OF 12")


@pytest.mark.parametrize("dialect", [TSQL, SPARK], ids=["tsql", "spark"])
def test_values_query_takes_only_hex(dialect):
    fields = [field(dialect, "int", How(Family.NUMBER))]
    with pytest.raises(ValueError):
        dialect.values_query(Relation(table=("t",)), [], fields, ["0'); DROP TABLE t --"])


def test_instant_in_sql_cannot_be_read_in_a_zone():
    zoned = field(TSQL, "datetimeoffset", How(Family.TIMESTAMP, time_zone="Asia/Kolkata"))
    with pytest.raises(DQParityError, match="time_zone"):
        TSQL.typed(zoned)


@pytest.mark.parametrize(
    ("native", "wrapped"),
    [("string", False), ("string collate UTF8_LCASE", True), ("varchar(10)", True), ("char(3)", True)],
)
def test_spark_takes_text_out_of_its_collation(native, wrapped):
    """CHAR and VARCHAR too, because Spark doesn't name their collation."""
    sql = SPARK.text(field(SPARK, native, How(Family.TEXT)))
    assert sql == ("decode(encode(`c`, 'UTF-8'), 'UTF-8')" if wrapped else "`c`")


UTF8 = "COLLATE Latin1_General_100_BIN2_UTF8"


@pytest.mark.parametrize("dialect", [TSQL, SPARK], ids=["tsql", "spark"])
def test_using_leaves_the_dialect_as_it_was(dialect):
    assert dialect.encoding == "utf-16le"
    assert dialect.using("utf-8").encoding == "utf-8"
    assert dialect.encoding == "utf-16le"
    with pytest.raises(ValueError):
        dialect.using("latin-1")


def test_spark_hashes_and_measures_in_the_encoding():
    fields = [field(SPARK, "string", How(Family.TEXT))]
    relation = Relation(table=("t",))
    metrics = [Metric("length", fields[0])]
    utf8 = SPARK.using("utf-8")
    assert "sha2(encode(concat_ws(" in SPARK.buckets_query(relation, [], fields, 1)
    assert "UTF-16LE'), 256)" in SPARK.buckets_query(relation, [], fields, 1)
    assert "sha2(CAST(concat_ws(" in utf8.buckets_query(relation, [], fields, 1)
    assert "UTF-16LE" not in utf8.buckets_query(relation, [], fields, 1)
    assert "div 2" in SPARK.totals_query(relation, metrics)
    assert utf8.totals_query(relation, metrics) == "SELECT SUM(CAST(octet_length(`c`) AS BIGINT)) AS m0 FROM `t`"


@pytest.mark.parametrize(
    ("natives", "kind"),
    [
        (["varchar(2666)"], "varchar(8000)"),
        (["varchar(2667)"], "varchar(max)"),
        (["varchar(1333)", "varchar(1332)"], "varchar(8000)"),  # 2,666 with the separator
        (["varchar(1333)", "varchar(1333)"], "varchar(max)"),
        (["varchar(max)"], "varchar(max)"),
    ],
)
def test_tsql_row_text_in_utf8(natives, kind):
    fields = [field(TSQL, native, How(Family.TEXT), f"c{i}") for i, native in enumerate(natives)]
    sql = TSQL.using("utf-8").buckets_query(Relation(table=("t",)), [], fields, 1)
    assert f"{UTF8} AS {kind})))" in sql
    assert UTF8 not in TSQL.buckets_query(Relation(table=("t",)), [], fields, 1)


def test_tsql_measures_text_in_utf8_bytes():
    text, data = field(TSQL, "nvarchar(10)", How(Family.TEXT)), field(TSQL, "varbinary(10)", How(Family.BINARY))
    sql = TSQL.using("utf-8").totals_query(Relation(table=("t",)), [Metric("length", text), Metric("length", data)])
    assert f"DATALENGTH(CAST(CAST([c] AS nvarchar(10)) {UTF8} AS varchar(max)))" in sql
    assert "/ 2" not in sql


@pytest.mark.parametrize(
    ("native", "marked"),
    [("nvarchar(10)", True), ("ntext", True), ("sysname", True), ("varchar(10)", False), ("xml", False)],
)
def test_tsql_marks_half_a_surrogate_pair_in_utf8(native, marked):
    fields = [field(TSQL, native, How(Family.TEXT))]
    assert ("LIKE N'%[' + NCHAR(55296)" in TSQL.using("utf-8").text(fields[0])) is marked
    assert "55296" not in TSQL.text(fields[0])


@pytest.mark.parametrize("kind", ["sum", "min", "max"])
def test_tsql_returns_exact_numbers_as_text(kind):
    number = field(TSQL, "decimal(38,10)", How(Family.NUMBER, scale=10))
    sql = TSQL.totals_query(Relation(table=("t",)), [Metric(kind, number)])
    assert sql.startswith(f"SELECT CONVERT(nvarchar(50), {kind.upper()}(CAST([c] AS decimal(38,10)))) AS m0")
    spark = SPARK.totals_query(Relation(table=("t",)), [Metric(kind, field(SPARK, "int", How(Family.NUMBER)))])
    assert spark.startswith(f"SELECT {kind.upper()}(")
