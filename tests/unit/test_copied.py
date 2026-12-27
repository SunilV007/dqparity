"""The copy of a source into the lakehouse, with fakes for the pipeline, the lakehouse's files and Spark."""

import json
import sys
from types import SimpleNamespace

import pytest

from dqparity.connections import copied
from dqparity.connections.copied import CopiedSide
from dqparity.connections.pipeline import PipelineError
from dqparity.errors import ConfigError, ConnectionFailed
from dqparity.model import ConnectionSpec, Relation

CONNECTION = ConnectionSpec(
    "shop", type=None, driver="copy", fabric_connection="12345678-0000-0000-0000-000000000000", fabric_type="Oracle"
)
ROOT = "abfss://ws@onelake.dfs.fabric.microsoft.com/lake/Tables/"


class Files:
    """The lakehouse's folders, as notebookutils.fs sees them."""

    def __init__(self):
        self.there: set[str] = set()
        self.removed: list[str] = []
        self.broken = False

    def exists(self, path):
        return path in self.there

    def rm(self, path, recurse):
        if self.broken:
            raise RuntimeError("no access")
        assert recurse
        self.removed.append(path)
        self.there.remove(path)


class World:
    def __init__(self, monkeypatch):
        self.files = Files()
        self.items: list[dict] = []
        self.pipelines: list[tuple] = []
        self.error: BaseException | None = None
        self.folder = "dbo/"  # where a successful copy lands; None writes nothing
        self.names = ["id"]
        self.statements: list[str] = []
        self.settings: dict[str, str] = {}
        self.conf = SimpleNamespace(set=self.settings.__setitem__)
        self.fabric = SimpleNamespace(lakehouse="lake", lakehouse_workspace="ws")
        monkeypatch.setitem(sys.modules, "notebookutils", SimpleNamespace(fs=self.files))
        monkeypatch.setattr(copied, "shared_runs", self.shared_runs)

    def shared_runs(self, name, activity):
        self.pipelines.append((name, activity))
        return SimpleNamespace(fabric=self.fabric, run=self.run)

    def run(self, item, mark):
        self.items.append(item)
        assert mark == item["table"]
        # A copy that fails or is interrupted may have written part of the table.
        if self.folder is not None:
            self.files.there.add(f"{ROOT}{self.folder}{item['table']}")
        if self.error:
            raise self.error
        return {}

    def newSession(self):
        return self

    def sql(self, statement):
        self.statements.append(statement)
        fields = [
            SimpleNamespace(name=name, metadata={}, dataType=SimpleNamespace(simpleString=lambda: "int"), nullable=True)
            for name in self.names
        ]
        return SimpleNamespace(schema=SimpleNamespace(fields=fields))

    def open(self, relation=None, connection=CONNECTION):
        return CopiedSide(connection, relation or Relation(table=("sales", "orders")), "shop: sales.orders", self)


@pytest.fixture
def world(monkeypatch):
    return World(monkeypatch)


@pytest.mark.parametrize("folder", ["", "dbo/"])
def test_reads_the_copy_and_drops_it(world, folder):
    world.folder = folder
    side = world.open()
    table = world.items[0]["table"]
    assert table.startswith("dqparity_copy_") and len(table) == 46
    assert side.relation == Relation(table=("delta", f"{ROOT}{folder}{table}"))
    assert side.version is None and side.label == "shop: sales.orders"
    assert [(column.name, column.type.widened) for column in side.columns()] == [("id", True)]
    assert world.statements[-1] == f"SELECT * FROM `delta`.`{ROOT}{folder}{table}` LIMIT 0"
    world.files.there.add(f"{ROOT}dbo/orders")
    side.close()
    side.close()
    assert world.files.removed == [f"{ROOT}{folder}{table}"]


def test_old_dates_are_read_in_a_session_of_its_own(world):
    world.open()
    assert set(world.settings.values()) == {"CORRECTED"} and len(world.settings) == 2


def test_the_pipeline_and_its_copy(world):
    world.open()
    name, activity = world.pipelines[0]
    assert name == "dqparity_copy_12345678"
    settings = activity["typeProperties"]
    assert settings["source"]["type"] == "OracleSource" and settings["enableStaging"] is False
    assert settings["sink"]["type"] == "LakehouseTableSink"
    assert settings["sink"]["datasetSettings"]["typeProperties"] == {
        "table": {"value": "@item().table", "type": "Expression"}
    }
    assert world.items[0]["sql"] == "SELECT * FROM sales.orders"


def test_the_database_goes_with_the_item(world):
    connection = ConnectionSpec(
        "erp", database="Sales", driver="copy", fabric_connection="abcdefgh", fabric_type="SQL", server="host"
    )
    world.open(connection=connection)
    assert world.items[0]["database"] == "Sales"
    assert "Sales" not in json.dumps(world.pipelines[0][1])


def test_snowflake_is_staged(world):
    connection = ConnectionSpec("snow", type=None, fabric_connection="abcdefgh", fabric_type="Snowflake")
    world.open(connection=connection)
    settings = world.pipelines[0][1]["typeProperties"]
    assert settings["enableStaging"] is True
    assert settings["source"]["exportSettings"] == {"type": "SnowflakeExportCopyCommand"}


@pytest.mark.parametrize(
    ("kind", "dialect", "relation", "sql"),
    [
        ("Oracle", None, Relation(table=("HR", "Order Lines")), 'SELECT * FROM HR."Order Lines"'),
        ("Db2", None, Relation(table=('a"b',), filter="x > 1"), 'SELECT * FROM "a""b" WHERE x > 1'),
        ("MySql", "mysql", Relation(table=("my shop", "t")), "SELECT * FROM `my shop`.t"),
        ("GoogleBigQuery", None, Relation(table=("my-project", "d", "t")), "SELECT * FROM `my-project`.d.t"),
        ("Oracle", None, Relation(query="SELECT 1 AS n FROM dual -- x"), "SELECT 1 AS n FROM dual -- x"),
        (
            "Oracle",
            None,
            Relation(query="SELECT n FROM t -- x", filter="n > 1"),
            "SELECT * FROM (SELECT n FROM t -- x\n) q WHERE (n > 1\n)",
        ),
    ],
)
def test_query_for_the_source(world, kind, dialect, relation, sql):
    connection = ConnectionSpec("c", type=dialect, fabric_connection="abcdefgh", fabric_type=kind)
    world.open(relation, connection)
    assert world.items[0]["sql"] == sql


@pytest.mark.parametrize(
    ("message", "expected"),
    [
        (
            "Failure happened on 'Source' side. 'Type=Some.SqlException,Message=Invalid object name 'sales.orders'.,"
            "Source=Provider,'",
            "source's own SQL, and that the connection's account can read the data. "
            "The pipeline said: Invalid object name 'sales.orders'.",
        ),
        (
            "ErrorCode=X,'Type=Some.HybridDeliveryException,Message=The interim data type TimeSpan is not supported in "
            "Delta format. Reason: Cannot find supported delta type for column name opens at, interim data type "
            "TimeSpan,Source=Lib,'",
            "can't write the column opens at, whose type it reads as TimeSpan.",
        ),
        ("'Type=System.InvalidOperationException,Message=Found duplicate column(s),Source=Lib,'", "Rename one"),
        ("'Type=A.FormatException,Message=Cannot convert value '4111' to a number.,Source=Lib,'", "value '...'"),
    ],
)
def test_a_failed_copy_leaves_nothing(world, message, expected):
    world.error = PipelineError(message)
    with pytest.raises(ConnectionFailed) as raised:
        world.open()
    assert str(raised.value).startswith("shop: sales.orders: the rows couldn't be copied")
    assert expected in str(raised.value) and "4111" not in str(raised.value)
    assert not world.files.there and len(world.files.removed) == 1


def test_an_interrupted_copy_leaves_nothing(world):
    world.error = KeyboardInterrupt()
    with pytest.raises(KeyboardInterrupt):
        world.open()
    assert not world.files.there


def test_a_copy_without_a_table(world):
    world.folder = None
    with pytest.raises(ConnectionFailed, match="without writing its table"):
        world.open()


def test_a_query_column_without_a_name(world):
    world.names = [""]
    with pytest.raises(ConfigError, match="Give every column an alias"):
        world.open(Relation(query="SELECT 1"))
    assert not world.files.there


def test_a_table_that_cant_be_dropped_is_named(world):
    side = world.open()
    world.files.broken = True
    with pytest.warns(UserWarning, match=world.items[0]["table"]):
        side.close()


COPY = {
    "source": {
        "type": "DelimitedTextSource",
        "datasetSettings": {"type": "DelimitedText", "typeProperties": {"location": {"fileName": "@a.csv"}}},
        "note": "x@{y}",
    },
    "translator": {"type": "TabularTranslator"},
    "enableStaging": True,
}


def test_a_copy_definition_is_run_again_as_it_was(world):
    relation = Relation(copy=COPY, filter="id > 1")
    side = CopiedSide(None, relation, relation.what, world)
    name, activity = world.pipelines[0]
    settings = activity["typeProperties"]
    assert name.startswith("dqparity_copy_of_") and relation.what == "DelimitedText @a.csv"
    assert settings["source"]["datasetSettings"]["typeProperties"]["location"]["fileName"] == "@@a.csv"
    assert settings["source"]["note"] == "x@@{y}"
    assert settings["translator"] == COPY["translator"] and settings["enableStaging"] is True
    assert set(world.items[0]) == {"table"} and side.relation.filter == "id > 1"
    side.close()
    assert not world.files.there

    CopiedSide(None, Relation(copy=COPY), "x", world)
    CopiedSide(None, Relation(copy={"source": {"type": "RestSource"}}), "x", world)
    assert world.pipelines[1][0] == name and world.pipelines[2][0] != name


@pytest.mark.parametrize(
    ("kind", "relation", "sql"),
    [
        ("AzureDataExplorer", Relation(table=("Events",)), "Events"),
        ("Kusto", Relation(table=("my events",)), "['my events']"),
        ("CosmosDB", Relation(table=("orders",), filter="c.n > 1"), "SELECT * FROM c WHERE c.n > 1"),
        ("Salesforce", Relation(query="SELECT Id FROM Account"), "SELECT Id FROM Account"),
        ("Vertica", Relation(table=("s", "t")), "SELECT * FROM s.t"),
    ],
)
def test_query_of_the_other_types(world, kind, relation, sql):
    connection = ConnectionSpec("c", type=None, fabric_connection="abcdefgh", fabric_type=kind)
    world.open(relation, connection)
    assert world.items[0]["sql"] == sql


@pytest.mark.parametrize(
    ("kind", "relation", "message"),
    [
        ("Salesforce", Relation(table=("Account",)), "SOQL has no SELECT"),
        ("Dynamics365", Relation(table=("account",)), "FetchXML has no SELECT"),
        ("Kusto", Relation(table=("t",), filter="a > 1"), "filter isn't used"),
        ("CosmosDB", Relation(query="SELECT * FROM c"), "give table"),
    ],
)
def test_what_the_other_types_refuse(world, kind, relation, message):
    connection = ConnectionSpec("c", type=None, fabric_connection="abcdefgh", fabric_type=kind)
    with pytest.raises(ConfigError, match=message):
        world.open(relation, connection)


def test_cosmos_names_its_container(world):
    connection = ConnectionSpec("c", type=None, fabric_connection="abcdefgh", fabric_type="CosmosDB")
    world.open(Relation(table=("orders",)), connection)
    dataset = world.pipelines[0][1]["typeProperties"]["source"]["datasetSettings"]
    assert dataset["typeProperties"]["collectionName"]["value"] == "@item().collection"
    assert world.items[0]["collection"] == "orders"


class Frame:
    def __init__(self, columns, error=None):
        self.columns, self.error, self.written = columns, error, []
        self.write = self

    def first(self):
        return [self.error]

    def withColumnRenamed(self, old, new):
        self.columns = [new if column == old else column for column in self.columns]
        return self

    def format(self, name):
        return self

    def option(self, key, value):
        return self

    def save(self, path):
        self.written.append(path)


class Kept:
    """The written table, as the check for errors reads it."""

    def __init__(self, row):
        self.columns = ["id", "dqparity_pq_metadata"]
        self.row = row

    def load(self, path):
        return self

    def format(self, name):
        return self

    def where(self, condition):
        return self

    def select(self, name):
        return self

    def first(self):
        return self.row


def power_query(world, monkeypatch, frame, later=None, connection=None):
    calls = []

    def execute(name, script, connections):
        calls.append((name, script, connections))
        if isinstance(frame, Exception):
            raise frame
        return frame

    notebookutils = SimpleNamespace(fs=world.files, powerquery=SimpleNamespace(executeQuery=execute))
    monkeypatch.setitem(sys.modules, "notebookutils", notebookutils)
    monkeypatch.setattr(copied, "Fabric", lambda: world.fabric)
    world.read = Kept(later)
    world.names = ["id", "dqparity_pq_metadata"]
    relation = Relation(power_query="let x = 1 in x", filter="id > 0")
    return copied.PowerQuerySide(connection, relation, "power query", world), calls


def test_power_query_is_written_once_and_dropped(world, monkeypatch):
    frame = Frame(["id", "PQ Arrow Metadata"])
    connection = ConnectionSpec("c", type=None, fabric_connection="abc")

    side, calls = power_query(world, monkeypatch, frame, connection=connection)

    assert calls == [("dqparity", "let x = 1 in x", "abc")]
    assert frame.written == [side.relation.table[1]] and "/Files/dqparity/" in frame.written[0]
    assert side.relation.filter == "id > 0" and [column.name for column in side.columns()] == ["id"]


@pytest.mark.parametrize(
    ("frame", "later"),
    [
        (Frame(["PQ Arrow Metadata"], '{"Error":"cannot apply 4111"}'), None),
        (Frame(["id", "PQ Arrow Metadata"]), ['{"Error":"cannot apply 4111"}']),
        (RuntimeError("status code 400"), None),
    ],
)
def test_power_query_errors(world, monkeypatch, frame, later):
    with pytest.raises(ConnectionFailed, match=r"Power Query couldn't run the query.*230 seconds"):
        power_query(world, monkeypatch, frame, later)


def test_a_runtime_without_power_query(world):
    with pytest.raises(ConfigError, match=r"no Power Query.*current Fabric Runtime"):
        copied.PowerQuerySide(None, Relation(power_query="1"), "power query", world)


def test_power_query_types_say_nothing_about_the_size(world, monkeypatch):
    side, _ = power_query(world, monkeypatch, Frame(["id", "PQ Arrow Metadata"]))

    (column,) = side.columns()
    assert column.type.untyped and column.type.widened
