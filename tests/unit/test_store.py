import json
from datetime import UTC, datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

from dqparity import store
from dqparity.model import CheckResult, Measure, Mismatch, RunResult, Status, TableResult

INDIA = timezone(timedelta(hours=5, minutes=30))
STARTED = datetime(2026, 3, 29, 1, 30, tzinfo=UTC)


def table(name="orders", status=Status.FAIL, **changes):
    values = dict(
        name=name,
        source="erp: sales.orders",
        target="sales.orders",
        status=status,
        checks=[
            CheckResult(
                "totals",
                status,
                "amount: sum differs",
                [Measure("sum", status, "amount", "10", "9", "-1", "differs")],
                "0.01",
                "SELECT 1",
                "SELECT 2",
                2,
            )
        ],
        mismatches=[Mismatch("different", {"order_id": "7", "city": "Zürich"}, "amount", "10", "9", "differs")],
        not_compared=[("shape", "geography can't be compared")],
        cutoff="updated_at before 2026-03-29 01:00:00",
        target_version=12,
        started_at=STARTED,
        finished_at=STARTED.astimezone(INDIA) + timedelta(seconds=5),
    )
    return TableResult(**(values | changes))


def run(*tables):
    return RunResult(
        run_id="r1",
        started_at=STARTED,
        finished_at=STARTED + timedelta(minutes=1),
        tables=list(tables),
        platform="fabric",
        workspace="w",
        notebook="n",
        run_ref=None,
        package_version="0.1.0",
    )


def named(tables, kind):
    """The rows of a results table as dicts."""
    schema, rows = tables[kind]
    columns = [part.split()[0] for part in schema.split(", ")]
    assert all(len(row) == len(columns) for row in rows)
    return [dict(zip(columns, row, strict=True)) for row in rows]


def test_run_row_counts_failed_and_errored_tables():
    tables = store.result_tables(run(table(), table("b", Status.ERROR), table("c", Status.WARN)))
    (row,) = named(tables, "runs")
    assert (row["status"], row["tables"], row["failed"], row["run_ref"]) == ("fail", 3, 2, None)


def test_check_measure_and_mismatch_rows():
    tables = store.result_tables(run(table()))
    (check,) = named(tables, "checks")
    assert check["check_name"] == "totals"
    assert check["target_version"] == 12 and check["source_version"] is None
    assert check["seconds"] == 2.0 and isinstance(check["seconds"], float)
    assert json.loads(check["not_compared"]) == {"shape": "geography can't be compared"}
    (measure,) = named(tables, "measures")
    assert (measure["check_name"], measure["column_name"], measure["difference"]) == ("totals", "amount", "-1")
    (mismatch,) = named(tables, "mismatches")
    assert json.loads(mismatch["keys"]) == {"order_id": "7", "city": "Zürich"}
    assert "Zürich" in mismatch["keys"]


def test_timestamps_are_aware_utc_for_the_right_instant():
    tables = store.result_tables(run(table()))
    (check,) = named(tables, "checks")
    assert check["checked_at"].utcoffset() == timedelta(0)
    assert check["checked_at"] == STARTED + timedelta(seconds=5)
    for kind in tables:
        for row in named(tables, kind):
            for value in row.values():
                assert not isinstance(value, datetime) or value.utcoffset() == timedelta(0)


def test_nothing_compared_leaves_not_compared_empty():
    (check,) = named(store.result_tables(run(table(not_compared=[]))), "checks")
    assert check["not_compared"] is None


class Spark:
    """Records the calls the writer makes."""

    def __init__(self, existing=("default",), failures=()):
        self.failures = list(failures)
        self.existing = set(existing)
        self.statements = []
        self.writes = []
        self.catalog = SimpleNamespace(
            currentDatabase=lambda: "default", databaseExists=lambda name: name in self.existing
        )

    def sql(self, statement):
        self.statements.append(statement)

    def createDataFrame(self, rows, schema):
        written = {"rows": rows, "schema": schema, "options": {}}
        spark = self

        class Writer:
            def format(self, name):
                written["format"] = name
                return self

            def mode(self, name):
                written["mode"] = name
                return self

            def option(self, key, value):
                written["options"][key] = value
                return self

            def saveAsTable(self, name):
                if spark.failures:
                    raise spark.failures.pop(0)
                spark.writes.append((name, written))

        return SimpleNamespace(write=Writer())


def test_save_appends_delta_tables_with_the_run_row_last():
    spark = Spark()
    assert store.save(run(table()), spark, None, "dqparity_") == "dqparity_"
    assert [name for name, _ in spark.writes] == [
        "`dqparity_mismatches`",
        "`dqparity_measures`",
        "`dqparity_checks`",
        "`dqparity_runs`",
    ]
    for _, written in spark.writes:
        assert (written["format"], written["mode"], written["options"]) == ("delta", "append", {"mergeSchema": "true"})
        assert written["schema"].startswith("run_id string")
    assert spark.statements == []


def test_save_creates_a_missing_schema():
    spark = Spark()
    assert store.save(run(), spark, "lake.dq", "p_") == "lake.dq.p_"
    assert spark.statements == ["CREATE SCHEMA IF NOT EXISTS `lake`.`dq`"]
    assert spark.writes[-1][0] == "`lake`.`dq`.`p_runs`"


def test_save_leaves_existing_schemas_alone():
    spark = Spark(existing={"`dq`"})
    store.save(run(), spark, "dq", "p_")
    store.save(run(), spark, "Default", "p_")  # the current schema needs nothing
    assert spark.statements == []


@pytest.fixture
def waits(monkeypatch):
    taken: list[float] = []
    monkeypatch.setattr(store.time, "sleep", taken.append)
    return taken


@pytest.mark.parametrize(
    "message",
    [
        "[DELTA_CONCURRENT_APPEND] ConcurrentAppendException: files were added by a concurrent update",
        "[DELTA_METADATA_CHANGED] MetadataChangedException: the metadata was changed",
        "ProtocolChangedException: the protocol was changed by a concurrent update",
        "[TABLE_OR_VIEW_ALREADY_EXISTS] Cannot create table or view `p_runs` because it already exists.",
    ],
)
def test_a_write_that_collides_with_another_run_is_tried_again(waits, message):
    spark = Spark(failures=[RuntimeError(message)] * 3)
    store.save(run(), spark, None, "p_")
    assert waits == [1.0, 2.0, 4.0]
    assert len(spark.writes) == 4


def test_a_write_is_given_up_after_three_retries(waits):
    spark = Spark(failures=[RuntimeError("ConcurrentAppendException")] * 4)
    with pytest.raises(RuntimeError, match="ConcurrentAppend"):
        store.save(run(), spark, None, "p_")
    assert len(waits) == 3 and spark.writes == []


def test_other_write_errors_are_raised_at_once(waits):
    error = RuntimeError("Permission denied\n\tat java.util.concurrent.ThreadPoolExecutor.runWorker")
    with pytest.raises(RuntimeError, match="Permission denied"):
        store.save(run(), Spark(failures=[error]), None, "p_")
    assert waits == []
