"""Copied sources on Fabric, with the test warehouse in the place of an external connection.

Run in a Fabric notebook or session with a default lakehouse. Makes a schema in the warehouse and a pipeline, and
removes both at the end.
"""

from __future__ import annotations

import os
import time
import uuid

import pytest

from dqparity import runner
from dqparity.connections import copied
from dqparity.connections.sqlserver import OdbcClient
from dqparity.errors import ConfigError, ConnectionFailed
from dqparity.model import ConnectionSpec, Relation, Settings, Status
from dqparity.platforms import detect

pytestmark = pytest.mark.live

WAREHOUSE = os.environ.get("DQPARITY_TEST_WAREHOUSE", "")
SCHEMA = "lp_copied_" + uuid.uuid4().hex[:8]
# A made-up connection ID: its first eight characters give the pipeline a name of this run's own.
COPY = ConnectionSpec(
    "source", type=None, driver="copy", fabric_connection=str(uuid.uuid4()), fabric_type="SQL", database=WAREHOUSE
)
PIPELINE = f"dqparity_copy_{COPY.fabric_connection[:8]}"
# Other runs may use the same lakehouse, so this run's temporary tables carry a name of their own.
TABLES = f"dqparity_copy_{SCHEMA[-8:]}_"


@pytest.fixture(scope="module")
def fabric():
    if detect().name != "fabric" or not WAREHOUSE:
        pytest.skip("needs Fabric and DQPARITY_TEST_WAREHOUSE")
    from dqparity.connections.fabric import Fabric

    found = Fabric()
    yield found
    pipeline = found.item("DataPipeline", PIPELINE)
    if pipeline:
        url = f"https://api.fabric.microsoft.com/v1/workspaces/{found.workspace}/items/{pipeline}"
        found._request("DELETE", url, "delete the test's pipeline", "")


@pytest.fixture(scope="module")
def warehouse(fabric):
    item = fabric.item("Warehouse", WAREHOUSE)
    url = f"https://api.fabric.microsoft.com/v1/workspaces/{fabric.workspace}/warehouses/{item}"
    endpoint = fabric._json("GET", url, "read the warehouse", "")["properties"]["connectionString"]
    return item, ConnectionSpec("wh", server=endpoint, database=WAREHOUSE)


@pytest.fixture(scope="module", autouse=True)
def stand_in(fabric, warehouse):
    """The Copy reads the warehouse instead of an external connection, and no connection is looked up."""
    item, spec = warehouse
    source = {
        "type": "DataWarehouseSource",
        "sqlReaderQuery": {"value": "@item().sql", "type": "Expression"},
        "queryTimeout": "02:00:00",
        "partitionOption": "None",
    }
    dataset = {
        "annotations": [],
        "type": "DataWarehouseTable",
        "schema": [],
        "typeProperties": {},
        "linkedService": {
            "name": "source",
            "properties": {
                "annotations": [],
                "type": "DataWarehouse",
                "typeProperties": {"endpoint": spec.server, "artifactId": item, "workspaceId": fabric.workspace},
            },
        },
    }
    sign_in = runner.sign_in
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(copied, "source_settings", lambda connection: {**source, "datasetSettings": dict(dataset)})
        patch.setattr(copied, "_PREFIX", TABLES)
        patch.setattr(runner, "sign_in", lambda c, spark=None: c if c.driver == "copy" else sign_in(c, spark))
        yield


@pytest.fixture(scope="module")
def tables(warehouse):
    client = OdbcClient(warehouse[1])

    def execute(sql):
        client._connection.cursor().execute(sql)
        client._connection.commit()

    execute(f"CREATE SCHEMA {SCHEMA}")
    execute(
        f"CREATE TABLE {SCHEMA}.orders (id int NOT NULL, [order note] varchar(40), flag bit, small smallint, "
        "big bigint, amount decimal(18,2), wide decimal(38,6), price real, ratio float, day date, "
        "seen datetime2(6), code char(5), payload varbinary(16), ref uniqueidentifier)"
    )
    execute(
        f"INSERT INTO {SCHEMA}.orders VALUES "
        "(1, 'Zoë \u2013 😀', 1, 32000, 9223372036854775807, 12.50, 12345678901234567890123456789012.123456, 1.5, 0.1, "
        "'2026-03-04', '2026-03-04 05:06:07.123456', 'ab', 0x0102FF, '6F9619FF-8B86-D011-B42D-00C04FC964FF'), "
        "(2, '', 0, -5, -1, -0.01, 0, -2.25, 1e300, '0001-01-01', '0001-01-01', '', 0x, NEWID()), "
        "(3, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL), "
        "(4, '  padded  ', 1, 1, 1, 1, -1, 3, -1.5, '1000-06-15', '9999-12-31 23:59:59.999999', 'abcde', 0x00, NULL)"
    )
    execute(f"CREATE TABLE {SCHEMA}.nothing (id int, label varchar(10), amount decimal(10,2))")
    execute(f"CREATE TABLE {SCHEMA}.opening (id int, opens_at time(6))")
    execute(f"INSERT INTO {SCHEMA}.opening VALUES (1, '05:06:07.5')")
    yield SCHEMA
    for name in ("orders", "nothing", "opening"):
        execute(f"DROP TABLE {SCHEMA}.{name}")
    execute(f"DROP SCHEMA {SCHEMA}")
    client.close()


def copies(fabric):
    """The temporary tables there are in the lakehouse."""
    import notebookutils

    root = f"abfss://{fabric.lakehouse_workspace}@onelake.dfs.fabric.microsoft.com/{fabric.lakehouse}/Tables"
    found = set()
    for folder in (root, f"{root}/dbo"):
        if notebookutils.fs.exists(folder):
            found |= {item.path for item in notebookutils.fs.ls(folder) if item.name.startswith(TABLES)}
    return found


@pytest.fixture(autouse=True)
def nothing_left(fabric):
    before = copies(fabric)
    yield
    assert copies(fabric) <= before


def open_copy(spark, **relation):
    return copied.CopiedSide(COPY, Relation(**relation), "source: test", spark)


def test_table_and_query_match_the_warehouse_read_by_odbc(spark, fabric, warehouse, tables):
    query = f"SELECT id, [order note], amount, seen FROM {tables}.orders WHERE id < 4"
    # No schema check: a copy keeps no declared lengths and reads a GUID as text, unlike the warehouse.
    checks = [
        {
            "name": name,
            "source": {"connection": "source", **source},
            "target": {"connection": "wh", **source},
            "keys": ["id"],
            "checks": ["row_count", "totals", "rows"],
        }
        for name, source in (("table", {"table": f"{tables}.orders"}), ("query", {"query": query}))
    ]
    settings = Settings(connections={"source": COPY, "wh": warehouse[1]})
    result = runner.run(checks, settings, results=False, raise_on_fail=False, spark=spark)
    for table in result.tables:
        found = {check.check: check for check in table.checks}
        print(table.name, table.status.value, [(c.check, c.status.value, c.message) for c in table.checks])
        print(table.not_compared)
        assert all(found[kind].status is Status.PASS for kind in ("row_count", "totals", "rows")), found
    pipeline = fabric.item("DataPipeline", PIPELINE)
    assert len(fabric.runs(pipeline)) == 1, "the two copies should share a run"


def test_an_empty_source(spark, tables):
    side = open_copy(spark, table=(tables, "nothing"))
    try:
        assert [(c.name, c.type.native) for c in side.columns()] == [
            ("id", "int"),
            ("label", "string"),
            ("amount", "decimal(10,2)"),
        ]
        assert side.rows(f"SELECT COUNT(*) FROM {side.dialect.quote('delta')}.`{side.relation.table[1]}`") == [(0,)]
    finally:
        side.close()


def test_names_delta_does_not_allow_stay_as_they_are(spark):
    names = ["with space", "a,b", "br(ac)ket{}", "semi;eq=", "dot.ted", "Zoë"]
    query = "SELECT " + ", ".join(f"{i} AS [{name}]" for i, name in enumerate(names))
    side = open_copy(spark, query=query, filter="[with space] = 0 -- kept")
    try:
        assert [column.name for column in side.columns()] == names
        quoted = ", ".join(side.dialect.quote(name) for name in names)
        assert side.rows(f"SELECT {quoted} FROM `delta`.`{side.relation.table[1]}`") == [tuple(range(len(names)))]
    finally:
        side.close()


@pytest.mark.parametrize(
    ("relation", "kind", "words"),
    [
        ({"table": (SCHEMA, "no_such_table")}, ConnectionFailed, "Invalid object name"),
        ({"table": (SCHEMA, "opening")}, ConnectionFailed, "can't write the column opens_at"),
        ({"query": "SELECT 1 AS a, 2 AS A"}, ConnectionFailed, "Rename one"),
        ({"query": "SELECT 1"}, ConfigError, "Give every column an alias"),
    ],
)
def test_a_copy_that_fails_leaves_nothing(spark, tables, relation, kind, words):
    with pytest.raises(kind) as raised:
        open_copy(spark, **relation)
    print(raised.value)
    assert words in str(raised.value)


def test_a_leftover_table_can_be_dropped_by_name(spark, fabric):
    side = open_copy(spark, query="SELECT 1 AS n")
    name = side._name
    try:
        for _ in range(30):  # the catalog can take a while to list a new table
            if spark.sql(f"SHOW TABLES LIKE '{name}'").count():
                break
            time.sleep(2)
        spark.sql(f"DROP TABLE {name}")
        assert not copies(fabric) & {side.relation.table[1]}
    finally:
        side.close()
