from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import pytest

from dqparity import store
from dqparity.connections import open_side, spark_tables
from dqparity.connections.spark_table import SparkSide
from dqparity.errors import ConnectionFailed
from dqparity.model import CheckResult, Family, Relation, RunResult, Settings, SideSpec, Status, TableResult

pytestmark = pytest.mark.spark

functions = pytest.importorskip("pyspark.sql.functions")


@pytest.fixture(scope="module")
def view(spark):
    frame = spark.sql(
        "SELECT CAST(1 AS BIGINT) AS id, CAST(2.50 AS DECIMAL(10,2)) AS amount, "
        "TIMESTAMP'2026-01-02 03:04:05Z' AS at, TIMESTAMP_NTZ'2026-01-02 03:04:05' AS seen, array(1) AS tags"
    )
    # A cast to CHAR or VARCHAR loses the declared type, so it is added the way Spark keeps it for tables.
    texts = [
        functions.lit("x").alias(name, metadata={"__CHAR_VARCHAR_TYPE_STRING": declared})
        for name, declared in (("code", "char(4)"), ("name", "varchar(7)"))
    ]
    frame = frame.select("*", *texts)
    frame.createOrReplaceTempView("lp_side_view")
    yield "lp_side_view"
    spark.catalog.dropTempView("lp_side_view")


def side(spark, **relation):
    return open_side(SideSpec(Relation(**relation)), Settings(connections={}), spark)


def test_only_a_string_without_a_length_is_widened(spark):
    frame = spark.sql("SELECT 'x' AS free, 1 AS id").select(
        "*", functions.lit("x").alias("name", metadata={"__CHAR_VARCHAR_TYPE_STRING": "varchar(7)"})
    )
    frame.createOrReplaceTempView("lp_widened_view")
    try:
        columns = side(spark, table=("lp_widened_view",)).columns()
    finally:
        spark.catalog.dropTempView("lp_widened_view")
    assert {column.name: column.type.widened for column in columns} == {"free": True, "id": False, "name": False}


def test_columns_of_a_view(spark, view):
    opened = side(spark, table=(view,))
    columns = {column.name: column.type for column in opened.columns()}
    assert [columns[name].family for name in ("id", "amount", "at", "seen", "tags")] == [
        Family.NUMBER,
        Family.NUMBER,
        Family.TIMESTAMP,
        Family.TIMESTAMP,
        Family.OTHER,
    ]
    assert columns["amount"].scale == 2
    assert (columns["code"].length, columns["code"].fixed) == (4, True)
    assert (columns["name"].length, columns["name"].fixed) == (7, False)
    assert columns["at"].instant and not columns["seen"].instant
    assert opened.label == view


def test_a_view_is_not_pinned(spark, view):
    opened = side(spark, table=(view,))
    assert opened.version is None and opened.relation.version is None
    opened.close()


def test_columns_of_a_query(spark, view):
    opened = side(spark, query=f"SELECT id AS key FROM {view} -- trailing comment")
    assert [column.name for column in opened.columns()] == ["key"]
    assert opened.label == "query"


def test_rows_are_plain_tuples(spark, view):
    rows = side(spark, table=(view,)).rows(f"SELECT id, amount FROM {view}")
    assert type(rows[0]) is tuple and rows[0][0] == 1


@pytest.mark.parametrize("zone", ["UTC", "Asia/Kolkata", "America/New_York"])
def test_clock_is_the_current_instant_in_any_session_zone(spark, view, zone):
    before = spark.conf.get("spark.sql.session.timeZone")
    spark.conf.set("spark.sql.session.timeZone", zone)
    try:
        now = side(spark, table=(view,)).now()
    finally:
        spark.conf.set("spark.sql.session.timeZone", before)
    assert now.utcoffset() == timedelta(0)
    assert abs(now - datetime.now(UTC)) < timedelta(minutes=1)


def test_a_wrong_table_name(spark):
    with pytest.raises(ConnectionFailed, match="lp_no_such_table: The table wasn't found"):
        side(spark, table=("lp_no_such_table",)).columns()


def test_temporary_views_are_not_listed(spark, view):
    assert view not in spark_tables(spark, spark.catalog.currentDatabase())


class VersionedSpark:
    """A session whose table has history, which local Spark can't create."""

    def __init__(self):
        self.statements = []

    def sql(self, statement):
        self.statements.append(statement)
        return SimpleNamespace(collect=lambda: [{"version": 12}], schema=SimpleNamespace(fields=[]))


def test_a_table_with_history_is_pinned():
    spark = VersionedSpark()
    opened = SparkSide(spark, Relation(table=("lake", "my table")), "lake.my table")
    assert opened.version == opened.relation.version == 12
    opened.columns()
    assert spark.statements == [
        "DESCRIBE HISTORY `lake`.`my table` LIMIT 1",
        "SELECT * FROM `lake`.`my table` VERSION AS OF 12 LIMIT 0",
        "SELECT * FROM `lake`.`my table` VERSION AS OF 12 LIMIT 0",
    ]


def test_a_given_version_is_kept():
    spark = VersionedSpark()
    assert SparkSide(spark, Relation(table=("t",), version=3), "t").version == 3
    assert spark.statements == []


@pytest.mark.parametrize("zone", ["UTC", "Asia/Kolkata", "America/New_York"])
def test_results_are_stored_as_the_right_instant(spark, zone):
    started = datetime(2026, 3, 8, 7, 30, tzinfo=UTC)  # inside New York's clock change
    table = TableResult(
        "t", "erp: t", "t", Status.PASS, [CheckResult("schema", Status.PASS, "ok")], [], [],
        started_at=started, finished_at=started,
    )  # fmt: skip
    run = RunResult("r", started, started, [table], "local", None, None, None, "0.1.0")
    before = spark.conf.get("spark.sql.session.timeZone")
    spark.conf.set("spark.sql.session.timeZone", zone)
    try:
        frames = {
            kind: spark.createDataFrame(rows, schema) for kind, (schema, rows) in store.result_tables(run).items()
        }
        stored = frames["runs"].selectExpr("unix_micros(started_at)").collect()[0][0]
        checked = frames["checks"].selectExpr("unix_micros(checked_at)").collect()[0][0]
        empty = [frames["measures"].count(), frames["mismatches"].count()]
    finally:
        spark.conf.set("spark.sql.session.timeZone", before)
    assert stored == checked == int(started.timestamp()) * 1_000_000
    assert empty == [0, 0]


def test_a_row_value_quoted_by_spark_is_not_shown():
    class Failing:
        def sql(self, statement):
            raise RuntimeError("[CAST_INVALID_INPUT] The value 'O'Brien' of the type STRING cannot be cast to INT.")

    with pytest.raises(ConnectionFailed, match="CAST_INVALID_INPUT") as caught:
        SparkSide(Failing(), Relation(query="SELECT 1 AS a"), "query").columns()
    assert "Brien" not in str(caught.value)
    assert caught.value.__suppress_context__


def test_dates_whose_calendar_spark_cannot_tell():
    class Failing:
        def sql(self, statement):
            raise RuntimeError("Job aborted: [INCONSISTENT_BEHAVIOR_CROSS_VERSION.READ_ANCIENT_DATETIME] You may ...")

    with pytest.raises(ConnectionFailed, match=r"^lake: .*calendar.*datetimeRebaseModeInRead.*CORRECTED"):
        SparkSide(Failing(), Relation(query="SELECT 1 AS a"), "lake").rows("SELECT 1")
