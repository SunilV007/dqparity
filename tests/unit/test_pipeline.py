import json
import threading
from decimal import Decimal

import pytest

from dqparity.connections import pipeline
from dqparity.connections.base import Failure
from dqparity.connections.pipeline import source_settings
from dqparity.errors import ConfigError, ConnectionFailed, LoginFailed
from dqparity.model import ConnectionSpec

CONNECTION = "aaaaaaaa-0000-0000-0000-000000000000"


def spec(kind="SQL", server="erp", database="shop"):
    return ConnectionSpec(
        name="erp", server=server, database=database, fabric_type=kind, fabric_connection=CONNECTION, driver="pipeline"
    )


@pytest.fixture(autouse=True)
def window(monkeypatch):
    """A wait for more items that no pause between two polls can be taken for."""
    monkeypatch.setattr(pipeline, "_WINDOW", 1.5)


class FakeFabric:
    """Runs pipelines in memory. `copy` turns an item into (status, error message or file content).

    A status of None means that the Copy never shows up. `run_status` is what the run itself says.
    """

    workspace, lakehouse, lakehouse_workspace = "ws", "lh", "lhws"

    def __init__(self, copy=None, run_status="InProgress", why=None):
        self.copy = copy or (lambda item: ("Succeeded", b'{"n":1}\r\n'))
        self.run_status, self.why = run_status, why
        self.lock = threading.Lock()
        self.started, self.files, self.deleted, self.pipelines = [], {}, [], []
        self.activity_errors = []

    def pipeline(self, name, definition):
        self.pipelines.append((name, definition))
        return "p1"

    def start(self, pipeline_id, parameters):
        with self.lock:
            self.started.append(parameters)
            return str(len(self.started) - 1)

    def activities(self, run, since):
        if self.activity_errors:
            raise self.activity_errors.pop(0)
        found = [{"activityType": "ForEach", "status": "InProgress"}]
        for item in self.started[int(run)]["items"]:
            status, content = self.copy(item)
            if status is None:
                continue
            sink = {"datasetSettings": {"typeProperties": {"location": {"folderPath": item["folder"]}}}}
            activity = {"activityType": "Copy", "status": status, "input": {"sink": sink}, "output": {"rowsRead": 1}}
            if status == "Failed":
                activity["error"] = {"message": content}
            elif status == "Succeeded":
                self.files[f"{item['folder']}/answer.json"] = content
            found.append(activity)
        return found

    def run_state(self, pipeline_id, run):
        return self.run_status, self.why

    def read_file(self, path):
        return self.files[path]

    def delete(self, path):
        self.deleted.append(path)


class Time:
    """A clock that only sleeping moves. The wait for more items lasts until `expected` of them have arrived."""

    def __init__(self, expected=1):
        self.now = 0.0
        self.expected = expected
        self.runs = None
        self.pauses = []

    def sleep(self, seconds):
        if seconds == pipeline._WINDOW:
            waited = threading.Event()
            while len(self.runs._pending) < self.expected:
                waited.wait(0.001)
        else:
            self.pauses.append(seconds)
            self.now += seconds

    def clock(self):
        return self.now


def make_runs(fake, expected=1):
    clock = Time(expected)
    clock.runs = pipeline.PipelineRuns(fake, "name", {"name": "copy"}, sleep=clock.sleep, clock=clock.clock)
    return clock.runs, clock


def run_all(runs, items):
    """Ask for every item at once; give the answers or errors in the same order."""
    results = [None] * len(items)

    def one(number):
        try:
            results[number] = runs.run(items[number], items[number]["folder"])
        except Exception as error:
            results[number] = error

    threads = [threading.Thread(target=one, args=(n,), daemon=True) for n in range(len(items))]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(20)
        assert not thread.is_alive()
    return results


def items(count, size=0):
    return [{"sql": "x" * size, "folder": f"folder-{number:03}"} for number in range(count)]


def test_items_asked_for_together_share_a_run_of_at_most_twenty():
    fake = FakeFabric()
    runs, _ = make_runs(fake, expected=45)
    assert run_all(runs, items(45)) == [{"rowsRead": 1}] * 45
    assert sorted(len(run["items"]) for run in fake.started) == [5, 20, 20]
    assert len(fake.pipelines) == 1
    assert fake.started[0]["workspace"] == "lhws" and fake.started[0]["lakehouse"] == "lh"


def test_a_run_holds_at_most_700_kb():
    fake = FakeFabric()
    runs, _ = make_runs(fake, expected=5)
    run_all(runs, items(5, size=300_000))
    assert sorted(len(run["items"]) for run in fake.started) == [1, 2, 2]


def test_later_items_get_a_later_run_and_the_threads_end():
    fake = FakeFabric()
    runs, _ = make_runs(fake)
    before = threading.active_count()
    run_all(runs, items(1))
    run_all(runs, items(1))
    assert len(fake.started) == 2
    for _ in range(100):
        if threading.active_count() == before:
            break
        threading.Event().wait(0.01)
    assert threading.active_count() == before


def test_a_query_too_long_for_fabric():
    runs, _ = make_runs(FakeFabric())
    with pytest.raises(ConfigError, match="too long"):
        runs.run({"sql": "x" * 960_000, "folder": "f"}, "f")


def test_a_failed_copy_fails_only_its_own_caller():
    broken = "folder-001"
    fake = FakeFabric(lambda item: ("Failed", "no such table") if item["folder"] == broken else ("Succeeded", b""))
    runs, _ = make_runs(fake, expected=3)
    first, second, third = run_all(runs, items(3))
    assert isinstance(second, pipeline.PipelineError) and str(second) == "no such table"
    assert first == third == {"rowsRead": 1}


def test_a_fast_copy_answers_before_a_slow_one(monkeypatch):
    # The fake clock runs freely while the first caller's thread waits for its turn.
    monkeypatch.setattr(pipeline, "_LONGEST_RUN", float("inf"))
    slow = threading.Event()
    fake = FakeFabric(lambda item: (None if item["folder"] == "folder-001" and not slow.is_set() else "Succeeded", b""))
    runs, _ = make_runs(fake, expected=2)
    answered = []

    def one(item):
        runs.run(item, item["folder"])
        answered.append(item["folder"])
        slow.set()

    threads = [threading.Thread(target=one, args=(item,), daemon=True) for item in items(2)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(20)
    assert answered == ["folder-000", "folder-001"]


@pytest.mark.parametrize(
    ("status", "message"),
    [
        ("Failed", "ended as Failed without an answer.*Fabric said: boom"),
        ("Cancelled", "was cancelled"),
        ("Completed", "ended as Completed without an answer"),
        ("Deduped", "ended as Deduped"),
    ],
)
def test_a_run_that_ends_without_an_answer_tells_every_caller(status, message):
    fake = FakeFabric(lambda item: (None, b""), run_status=status, why="boom")
    runs, clock = make_runs(fake, expected=2)
    errors = run_all(runs, items(2))
    assert errors[0] is not errors[1]
    for error in errors:
        with pytest.raises(ConnectionFailed, match=message):
            raise error
    assert clock.now >= pipeline._AFTER_END


def test_nobody_waits_for_ever():
    runs, clock = make_runs(FakeFabric(lambda item: (None, b"")))
    (error,) = run_all(runs, items(1))
    assert isinstance(error, ConnectionFailed) and "within three hours" in str(error)
    assert clock.pauses[0] == 4.0 and clock.pauses[-1] == 15.0


def test_polling_rides_over_a_few_failures():
    fake = FakeFabric()
    fake.activity_errors = [ConnectionFailed("broken")] * 4
    runs, _ = make_runs(fake)
    assert run_all(runs, items(1)) == [{"rowsRead": 1}]


def test_polling_that_keeps_failing_tells_the_callers():
    fake = FakeFabric()
    fake.activity_errors = [ConnectionFailed("broken")] * 9
    runs, _ = make_runs(fake)
    (error,) = run_all(runs, items(1))
    assert str(error) == "broken"


@pytest.mark.parametrize("error", [ConfigError("no right"), ZeroDivisionError("oops")])
def test_a_run_that_cannot_start(error):
    fake = FakeFabric()

    def refuse(pipeline_id, parameters):
        raise error

    fake.start = refuse
    runs, _ = make_runs(fake, expected=2)
    for got in run_all(runs, items(2)):
        assert isinstance(got, ConfigError if isinstance(error, ConfigError) else ConnectionFailed)
        assert str(error) in str(got)
    assert runs._pipeline is None


def test_no_default_lakehouse():
    fake = FakeFabric()
    fake.lakehouse = None
    with pytest.raises(ConfigError, match="Attach one"):
        pipeline.PipelineRuns(fake, "name", {})


@pytest.mark.parametrize(
    ("kind", "server", "source", "setting", "dataset"),
    [
        ("SQL", "x.database.windows.net,1433", "AzureSqlSource", "sqlReaderQuery", "AzureSqlTable"),
        ("SQL", "erp", "SqlServerSource", "sqlReaderQuery", "SqlServerTable"),
        ("AzureSqlMI", "erp", "SqlMISource", "sqlReaderQuery", "AzureSqlMITable"),
        ("MySql", "erp", "MySqlSource", "query", "MySqlTable"),
        ("MariaDBForPipeline", "erp", "MariaDBSource", "query", "MariaDBTable"),
        ("PostgreSQL", "erp", "PostgreSqlV2Source", "query", "PostgreSqlV2Table"),
        ("Oracle", "erp", "OracleSource", "oracleReaderQuery", "OracleTable"),
    ],
)
def test_source_settings(kind, server, source, setting, dataset):
    found = pipeline.source_settings(spec(kind, server))
    assert found["type"] == source
    assert found[setting] == {"value": "@item().sql", "type": "Expression"}
    assert found["datasetSettings"]["type"] == dataset
    assert found["datasetSettings"]["externalReferences"] == {"connection": CONNECTION}
    expected = {"database": "shop"} if setting == "sqlReaderQuery" else {}
    assert found["datasetSettings"]["typeProperties"] == expected


def test_an_unknown_type():
    with pytest.raises(ConfigError, match=r"type MongoDB.*SapHana"):
        pipeline.source_settings(spec("MongoDB"))


@pytest.fixture
def client(monkeypatch):
    made = {}

    def make(fake, kind="SQL", database="shop", known=()):
        def shared(name, activity):
            if not made:
                runs, _ = make_runs(fake)
                made["runs"], made["name"], made["activity"] = runs, name, activity
            return made["runs"]

        monkeypatch.setattr(pipeline, "shared_runs", shared)
        return pipeline.PipelineClient(spec(kind, database=database), known), made

    return make


def test_rows_of_an_answer(client):
    lines = [
        '{"n":1,"d":12345678901234567890.123456,"f":1.5E+308,"none":null,"empty":""}',
        '{"n":2,"d":-0.10,"f":0.1,"none":"a\u2028b\u0085c\\u000bd","empty":"Zo\u00eb"}',
    ]
    fake = FakeFabric(lambda item: ("Succeeded", ("\ufeff" + "\r\n".join(lines) + "\r\n").encode("utf-8")))
    made, seen = client(fake)
    first, second = made.rows("SELECT 1")
    assert first == (1, Decimal("12345678901234567890.123456"), Decimal("1.5E+308"), None, "")
    assert str(second[1]) == "-0.10"
    assert second[3:] == ("a\u2028b\u0085c\u000bd", "Zo\u00eb")
    (item,) = fake.started[0]["items"]
    assert item["sql"] == "SELECT 1" and item["database"] == "shop" and item["folder"].startswith("dqparity/")
    assert fake.deleted == [item["folder"]]
    assert seen["name"] == "dqparity_query_aaaaaaaa"
    source = seen["activity"]["typeProperties"]["source"]
    assert source["datasetSettings"]["typeProperties"]["database"]["value"] == "@item().database"


def test_an_empty_answer_and_no_database_for_mysql(client):
    fake = FakeFabric(lambda item: ("Succeeded", b""))
    made, _ = client(fake, "MySql")
    assert made.rows("SELECT 1") == []
    assert "database" not in fake.started[0]["items"][0]


def test_files_are_deleted_when_reading_fails(client):
    fake = FakeFabric(lambda item: ("Succeeded", b"not json\n"))
    made, _ = client(fake)
    with pytest.raises(ValueError, match="Expecting value"):
        made.rows("SELECT 1")
    assert len(fake.deleted) == 1


def test_a_file_that_cannot_be_deleted_is_only_a_warning(client):
    fake = FakeFabric()

    def refuse(path):
        raise ConnectionFailed("no")

    fake.delete = refuse
    made, _ = client(fake)
    with pytest.warns(UserWarning, match="Couldn't delete Files/dqparity/"):
        assert made.rows("SELECT 1") == [(1,)]


@pytest.mark.parametrize(
    ("message", "kind", "said"),
    [
        (
            "Failure happened on 'source' side. ErrorCode=x,Type=System.Data.SqlClient.SqlException,"
            "Message=Invalid object name 'dbo.nothing'.,Source=.Net",
            ConnectionFailed,
            "erp: No such table. The server said: Invalid object name 'dbo.nothing'.",
        ),
        ("Type=x.SqlException,Message=Login failed for user 'x'.,Source=y", LoginFailed, "Manage connections"),
        (
            "Failed to resolve connection 'x'. ErrorCode: 'DMTS_EntityNotFoundOrUnauthorized'.",
            ConnectionFailed,
            "ask its owner to share it",
        ),
        ("Fabric activity failed. 'The value in key 'password' is not found '.", LoginFailed, "holds no password"),
        (
            "Type=x.SqlException,Message=Conversion failed when converting the value 'abc' to int.,Source=y",
            ConnectionFailed,
            "the value '...'",
        ),
    ],
)
def test_a_failed_query(client, message, kind, said):
    fake = FakeFabric(lambda item: ("Failed", message))
    made, _ = client(fake, known=(Failure("Invalid object name", "No such table."),))
    with pytest.raises(kind) as raised:
        made.rows("SELECT * FROM dbo.nothing")
    assert said in str(raised.value) and "abc" not in str(raised.value)
    assert len(fake.deleted) == 1


def test_columns_of_a_query_cannot_be_read(client):
    made, _ = client(FakeFabric())
    with pytest.raises(ConfigError, match="Create a view"):
        made.describe_query("SELECT 1")


def test_200_000_rows_are_read_quickly():
    line = json.dumps({"a": "0" * 64, "b": "f" * 64}) + "\r\n"
    rows = pipeline._answer((line * 200_000).encode())
    assert len(rows) == 200_000 and rows[-1] == ("0" * 64, "f" * 64)


@pytest.mark.parametrize(
    ("kind", "server", "source", "query", "dataset"),
    [
        ("SQL", "x.sql.azuresynapse.net", "SqlDWSource", "sqlReaderQuery", "AzureSqlDWTable"),
        ("AmazonRdsForOracle", "h", "AmazonRdsForOracleSource", "oracleReaderQuery", "AmazonRdsForOracleTable"),
        ("GreenplumForPipeline", "h", "GreenplumSource", "query", "GreenplumTable"),
        ("Vertica", "h", "VerticaSource", "query", "VerticaTable"),
        ("InformixForPipeline", "h", "InformixSource", "query", "InformixTable"),
        ("Presto", "h", "PrestoSource", "query", "PrestoObject"),
        ("MicrosoftAccess", "h", "MicrosoftAccessSource", "query", "MicrosoftAccessTable"),
        ("Cassandra", "h", "CassandraSource", "query", "CassandraTable"),
        ("AzureDataExplorer", "h", "AzureDataExplorerSource", "query", "AzureDataExplorerTable"),
        ("CosmosDB", "h", "CosmosDbSqlApiSource", "query", "CosmosDbSqlApiCollection"),
        ("Salesforce", "h", "SalesforceV2Source", "query", "SalesforceV2Object"),
        ("SalesforceServiceCloud", "h", "SalesforceServiceCloudV2Source", "query", "SalesforceServiceCloudV2Object"),
        ("Dynamics365", "h", "DynamicsSource", "query", "DynamicsEntity"),
        ("DynamicsCrm", "h", "DynamicsSource", "query", "DynamicsEntity"),
    ],
)
def test_the_copy_source_of_the_other_types(kind, server, source, query, dataset):
    spec = ConnectionSpec("c", server=server, fabric_connection="id", fabric_type=kind, type=None)

    settings = source_settings(spec)

    assert settings["type"] == source and settings[query]["value"] == "@item().sql"
    assert settings["datasetSettings"]["type"] == dataset
    assert settings["datasetSettings"]["externalReferences"] == {"connection": "id"}
