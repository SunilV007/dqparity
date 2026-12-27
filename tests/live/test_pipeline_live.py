"""Queries through a real pipeline, in a Fabric notebook.

No external connection exists for tests, so the test warehouse stands in for one: the Copy's source names it
directly. Set DQPARITY_TEST_WAREHOUSE (its name) and DQPARITY_TEST_WAREHOUSE_SERVER. The notebook needs a
default lakehouse. The pipeline that the tests make is deleted afterwards.
"""

from __future__ import annotations

import os
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest

from dqparity.connections import pipeline
from dqparity.connections.sqlserver import FAILURES
from dqparity.errors import ConnectionFailed
from dqparity.model import ConnectionSpec
from dqparity.platforms import detect

pytestmark = pytest.mark.live

_API = "https://api.fabric.microsoft.com/v1/"


@pytest.fixture(scope="module")
def setup():
    name, host = (os.environ.get(f"DQPARITY_TEST_{key}") for key in ("WAREHOUSE", "WAREHOUSE_SERVER"))
    if detect().name != "fabric" or not name or not host:
        pytest.skip("needs a Fabric notebook, DQPARITY_TEST_WAREHOUSE and DQPARITY_TEST_WAREHOUSE_SERVER")
    fabric = pipeline.Fabric()
    warehouse = fabric.item("Warehouse", name)
    connection = str(uuid.uuid4())  # only names the pipeline

    def source_settings(spec):
        return {
            "type": "DataWarehouseSource",
            "sqlReaderQuery": {"value": "@item().sql", "type": "Expression"},
            "queryTimeout": "02:00:00",
            "partitionOption": "None",
            "datasetSettings": {
                "annotations": [],
                "type": "DataWarehouseTable",
                "schema": [],
                "typeProperties": {},
                "linkedService": {
                    "name": "source",
                    "properties": {
                        "annotations": [],
                        "type": "DataWarehouse",
                        "typeProperties": {"endpoint": host, "artifactId": warehouse, "workspaceId": fabric.workspace},
                    },
                },
            },
        }

    patch = pytest.MonkeyPatch()
    patch.setattr(pipeline, "source_settings", source_settings)
    spec = ConnectionSpec(name="wh", server=host, fabric_type="SQL", fabric_connection=connection, driver="pipeline")
    client = pipeline.PipelineClient(spec, FAILURES)
    folders: list[str] = []
    delete = client._runs.fabric.delete

    def remembered(path):
        folders.append(path)
        delete(path)

    patch.setattr(client._runs.fabric, "delete", remembered)
    title = f"dqparity_query_{connection[:8]}"
    yield client, fabric, title, folders
    patch.undo()
    found = fabric.item("DataPipeline", title)
    if found:
        fabric._request("DELETE", f"{_API}workspaces/{fabric.workspace}/items/{found}", "delete it", "")


def _runs(setup):
    fabric, title = setup[1:3]
    return fabric.runs(fabric.item("DataPipeline", title))


def _number(n):
    return f"SELECT CAST({n} AS int) AS n"


def _utc(text):
    return datetime.fromisoformat(text[:26].rstrip("Z")).replace(tzinfo=UTC)


def test_one_query_and_what_the_polling_adds(setup):
    client, fabric = setup[:2]
    for attempt in range(3):
        started, before = datetime.now(UTC), time.monotonic()
        assert client.rows(_number(attempt)) == [(attempt,)]
        seconds, answered = time.monotonic() - before, datetime.now(UTC)
        run = _runs(setup)[0]["id"]
        copy = next(a for a in fabric.activities(run, started - timedelta(days=1)) if a["activityType"] == "Copy")
        begun, ended = _utc(copy["activityRunStart"]), _utc(copy["activityRunEnd"])
        print(
            f"one query: {seconds:.1f}s; Copy began after {(begun - started).total_seconds():.1f}s, "
            f"took {(ended - begun).total_seconds():.1f}s, answer {(answered - ended).total_seconds():.1f}s after it"
        )


def test_25_queries_at_once_share_two_runs(setup):
    client = setup[0]
    before, started = len(_runs(setup)), time.monotonic()
    with ThreadPoolExecutor(25) as pool:
        answers = list(pool.map(lambda n: client.rows(_number(n)), range(25)))
    print(f"25 queries at once: {time.monotonic() - started:.1f}s")
    assert answers == [[(n,)] for n in range(25)]
    assert len(_runs(setup)) == before + 2


def test_two_groups_that_overlap(setup):
    client = setup[0]
    seconds: dict[int, float] = {}

    def group(first):
        time.sleep(first / 10)  # the second group starts 10 seconds after the first
        started = time.monotonic()
        with ThreadPoolExecutor(3) as pool:
            assert list(pool.map(lambda n: client.rows(_number(n)), range(first, first + 3))) == [
                [(n,)] for n in range(first, first + 3)
            ]
        seconds[first] = time.monotonic() - started

    before = len(_runs(setup))
    with ThreadPoolExecutor(2) as pool:
        list(pool.map(group, (0, 100)))
    newest = _runs(setup)[:2]
    assert len(_runs(setup)) == before + 2
    second, first = newest
    print(
        f"overlapping groups: {seconds[0]:.1f}s and {seconds[100]:.1f}s; "
        f"first run {first['startTimeUtc']} to {first['endTimeUtc']}, second from {second['startTimeUtc']}"
    )
    # The same pipeline ran twice at once: the second didn't wait for the first.
    assert _utc(second["startTimeUtc"]) < _utc(first["endTimeUtc"])
    assert seconds[100] < seconds[0] + 20


def test_a_wrong_query_next_to_good_ones(setup):
    client = setup[0]
    queries = [_number(1), "SELECT * FROM dbo.dqparity_no_such_table", _number(3), "SELECT CAST('abc' AS int) AS n"]

    def ask(sql):
        try:
            return client.rows(sql)
        except ConnectionFailed as error:
            return str(error)

    with ThreadPoolExecutor(4) as pool:
        first, missing, third, unreadable = pool.map(ask, queries)
    print(f"wrong table: {missing}\nwrong value: {unreadable}")
    assert first == [(1,)] and third == [(3,)]
    assert missing.startswith("wh: The table wasn't found.") and "dqparity_no_such_table" in missing
    assert unreadable.startswith("wh: The database reported an error.") and "abc" not in unreadable


def test_values_of_every_kind(setup):
    client = setup[0]
    text = (
        "CONCAT(N'a', NCHAR(10), N'b', NCHAR(13), NCHAR(11), N'\"\\''', NCHAR(8232), NCHAR(133), NCHAR(9), N'Zoë 😀')"
    )
    (row,) = client.rows(
        f"SELECT {text} AS t, CAST(NULL AS varchar(5)) AS nothing, CAST('' AS varchar(5)) AS empty_text, "
        "CAST('1234567890123456789012.345678' AS decimal(28,6)) AS big, CAST(-0.10 AS decimal(5,2)) AS small, "
        "CAST(9223372036854775807 AS bigint) AS whole, CAST(0.1 AS float) AS f, CAST(1 AS bit) AS b"
    )
    assert row[:3] == ("a\nb\r\x0b\"\\'\u2028\x85\tZoë 😀", None, "")
    assert row[3:5] == (Decimal("1234567890123456789012.345678"), Decimal("-0.10"))
    assert row[5:7] == (9223372036854775807, Decimal("0.1"))
    print(f"a bit comes as {row[7]!r}")


def test_an_empty_answer(setup):
    assert setup[0].rows("SELECT CAST(1 AS int) AS n WHERE 1 = 0") == []


def test_200_000_rows_of_hashes(setup):
    client = setup[0]
    ten = "(VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9))"
    tables = " CROSS JOIN ".join(f"{ten} AS t{n}(d{n})" for n in range(6))
    number = " + ".join(f"t{n}.d{n} * {10**n}" for n in range(6))
    sql = (
        "SELECT CONVERT(varchar(64), HASHBYTES('SHA2_256', CONCAT('k', n)), 2) AS k, "
        "CONVERT(varchar(64), HASHBYTES('SHA2_256', CONCAT('r', n)), 2) AS r "
        f"FROM (SELECT {number} AS n FROM {tables}) AS numbers WHERE n < 200000"
    )
    started = time.monotonic()
    rows = client.rows(sql)
    print(f"200,000 rows: {time.monotonic() - started:.1f}s")
    assert len(rows) == 200_000 and len({k for k, _ in rows}) == 200_000
    assert all(len(k) == 64 and len(r) == 64 for k, r in rows[:1000])


def test_tables_checked_by_several_threads(setup):
    client = setup[0]
    before, started = len(_runs(setup)), time.monotonic()

    def table(n):
        for step in range(2):  # as a table asks for its columns, then its totals
            assert client.rows(_number(n * 10 + step)) == [(n * 10 + step,)]

    threads = [threading.Thread(target=table, args=(n,)) for n in range(10)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(600)
        assert not thread.is_alive()
    print(f"10 threads of 2 queries: {time.monotonic() - started:.1f}s in {len(_runs(setup)) - before} runs")


def test_the_pipeline_is_made_once_and_updated_when_it_changes(setup):
    client, fabric, title = setup[:3]
    definition = client._runs._definition
    found = fabric.item("DataPipeline", title)
    described = fabric._find("DataPipeline", title)["description"]
    assert fabric.pipeline(title, definition) == found
    changed = {"properties": {**definition["properties"], "annotations": ["changed"]}}
    assert fabric.pipeline(title, changed) == found
    assert fabric._find("DataPipeline", title)["description"] != described
    assert fabric.pipeline(title, definition) == found
    assert fabric._find("DataPipeline", title)["description"] == described
    assert client.rows(_number(5)) == [(5,)]


def test_no_file_is_left(setup):
    import notebookutils

    folders = setup[3]
    assert folders, "run the whole file"
    left = [folder for folder in folders if notebookutils.fs.exists(f"Files/{folder}")]
    print(f"{len(folders)} answer folders, {len(left)} left")
    assert not left
