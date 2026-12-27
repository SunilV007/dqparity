"""The SQL Server side against a real database, and a Fabric warehouse when one is configured."""

import os
import traceback
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest

from dqparity.connections import open_client, sign_in
from dqparity.connections.sqlserver import OdbcClient, SqlServerSide, is_warehouse
from dqparity.errors import ConnectionFailed, LoginFailed
from dqparity.model import ConnectionSpec, Family, Relation

pytestmark = pytest.mark.live

SCHEMA = f"lp_test_{uuid4().hex[:8]}"  # its own for each run, so that two runs can't drop each other's tables
NEEDED = ("DQPARITY_TEST_SERVER", "DQPARITY_TEST_DATABASE", "DQPARITY_TEST_TOKEN")
AUTH = {"access_token": {"env": "DQPARITY_TEST_TOKEN"}}


def connection(server="DQPARITY_TEST_SERVER", database="DQPARITY_TEST_DATABASE"):
    if not all(os.environ.get(name) for name in (*NEEDED, server, database)):
        pytest.skip(f"set {server}, {database} and DQPARITY_TEST_TOKEN")
    return ConnectionSpec("test", server=os.environ[server], database=os.environ[database], auth=AUTH)


def warehouse_connection():
    return connection("DQPARITY_TEST_WAREHOUSE_SERVER", "DQPARITY_TEST_WAREHOUSE")


class Opened:
    """Opens sides and closes them after the test."""

    def __init__(self):
        self.sides = []

    def __call__(self, spec, table=None, query=None):
        relation = Relation(table=table, query=query)
        side = SqlServerSide(open_client(spec), relation, "test: side")
        self.sides.append(side)
        return side


@pytest.fixture
def opened():
    opener = Opened()
    yield opener
    for side in opener.sides:
        side.close()


class Admin:
    """Changes the test schema, which the package itself never does."""

    def __init__(self, spec):
        self.client = OdbcClient(spec)
        self.client._connection.autocommit = True

    def run(self, statement):
        self.client._execute(statement, lambda cursor: None)

    def drop_schema(self):
        for table in SqlServerSide.tables(self.client, SCHEMA):
            self.run(f"DROP TABLE {SCHEMA}.[{table}]")
        self.run(f"DROP SCHEMA IF EXISTS {SCHEMA}")


@pytest.fixture(scope="module")
def admin():
    admin = Admin(connection())
    admin.run(f"CREATE SCHEMA {SCHEMA}")
    admin.run(
        f"CREATE TABLE {SCHEMA}.types (id int NOT NULL, line int NOT NULL, amount decimal(18,2), "
        "name nvarchar(50), code char(3), notes nvarchar(max), made datetime2(3), seen datetimeoffset(7), "
        "old datetime, at time(2), price money, blob varbinary(16), version rowversion, ref uniqueidentifier, "
        "place geography, extra sql_variant, short sysname NULL, PRIMARY KEY (line, id))"
    )
    admin.run(f"CREATE TABLE {SCHEMA}.plain (id int)")
    yield admin
    admin.drop_schema()
    admin.client.close()


def test_columns_of_a_table(admin, opened):
    columns = {c.name: c for c in opened(connection(), table=(SCHEMA, "types")).columns()}
    natives = {name: column.type.native for name, column in columns.items()}
    assert natives["amount"] == "decimal(18,2)"
    assert natives["name"] == "nvarchar(50)"
    assert natives["notes"] == "nvarchar(max)"
    assert natives["seen"] == "datetimeoffset(7)"
    assert (natives["version"], columns["version"].type.family) == ("timestamp", Family.BINARY)
    assert columns["place"].type.family is Family.OTHER
    assert columns["extra"].type.family is Family.OTHER
    assert columns["short"].type.family is Family.TEXT
    assert not columns["id"].nullable and columns["amount"].nullable
    assert list(columns)[:3] == ["id", "line", "amount"]


def test_columns_of_system_views(opened):
    columns = {c.name: c.type.family for c in opened(connection(), table=("sys", "objects")).columns()}
    assert columns["name"] is Family.TEXT
    assert columns["object_id"] is Family.NUMBER
    assert columns["create_date"] is Family.TIMESTAMP
    assert opened(connection(), table=("INFORMATION_SCHEMA", "TABLES")).columns()


def test_columns_of_a_query(opened):
    query = "SELECT CAST(1 AS bigint) AS a, N'x''y' AS b, CAST(NULL AS date) AS c -- note"
    columns = opened(connection(), query=query).columns()
    assert [(c.name, c.type.native) for c in columns] == [("a", "bigint"), ("b", "nvarchar(3)"), ("c", "date")]


def test_the_columns_of_a_whole_schema_are_the_tables_own(admin, opened):
    spec = connection()
    client = open_client(spec)
    try:
        listed = SqlServerSide.tables(client, SCHEMA)["types"]
    finally:
        client.close()
    own = opened(spec, table=(SCHEMA, "types")).columns()
    assert [(c.name, c.type.family, c.nullable) for c in listed] == [(c.name, c.type.family, c.nullable) for c in own]


def test_primary_keys_and_table_list(admin):
    spec = connection()
    client = open_client(spec)
    try:
        for schema in (SCHEMA, f"[{spec.database}].{SCHEMA}"):
            assert sorted(SqlServerSide.tables(client, schema)) == ["plain", "types"]
            assert SqlServerSide.primary_keys(client, schema) == {"types": ["line", "id"]}
    finally:
        client.close()


def test_one_side_reads_one_snapshot(admin, opened):
    spec = connection()
    count = f"SELECT COUNT(*) AS n FROM {SCHEMA}.plain"
    allowed = admin.client.rows(
        "SELECT COUNT(*) AS n FROM sys.databases WHERE name = DB_NAME() AND snapshot_isolation_state = 1"
    )
    if allowed[0][0] == 0:
        pytest.skip("the database doesn't allow snapshot isolation")
    side = opened(spec, table=(SCHEMA, "plain"))
    assert not side._client._connection.autocommit
    before = side.rows(count)[0][0]
    admin.run(f"INSERT INTO {SCHEMA}.plain (id) VALUES (1)")
    assert side.rows(count)[0][0] == before
    assert opened(spec, table=(SCHEMA, "plain")).rows(count)[0][0] == before + 1


def check_clock(side):
    now = side.now()
    assert now.utcoffset() is not None
    assert abs(now - datetime.now(UTC)) < timedelta(minutes=5)


def test_clock(opened):
    check_clock(opened(connection(), table=("sys", "objects")))


def test_a_wrong_table_name(opened):
    side = opened(connection(), table=("dbo", "lp_no_such_table"))
    with pytest.raises(ConnectionFailed, match="table wasn't found"):
        side.columns()
    with pytest.raises(ConnectionFailed, match="table wasn't found"):
        side.rows("SELECT COUNT(*) AS n FROM dbo.lp_no_such_table")


def test_a_wrong_database():
    spec = connection()
    wrong = ConnectionSpec("test", server=spec.server, database="lp_no_such_database", auth=AUTH)
    with pytest.raises(ConnectionFailed) as caught:
        open_client(wrong)
    assert "database wasn't found" in str(caught.value)


def test_a_bad_token_is_not_repeated(monkeypatch):
    spec = connection()
    bad = os.environ["DQPARITY_TEST_TOKEN"][:-20] + "A" * 20
    monkeypatch.setenv("DQPARITY_TEST_TOKEN", bad)
    with pytest.raises(LoginFailed) as caught:
        sign_in(spec)
    shown = "".join(traceback.format_exception(caught.value))
    assert bad not in shown
    assert bad[:40] not in shown
    assert "Login failed" in str(caught.value)


def test_a_pooled_session_is_not_handed_to_another_token(monkeypatch):
    spec = connection()
    good = os.environ["DQPARITY_TEST_TOKEN"]
    # The driver manager only sometimes hands out a pooled session, so one attempt could miss the fault. Azure SQL
    # stops answering an address after many failed logins, so there can't be a lot of them.
    for _ in range(4):
        monkeypatch.setenv("DQPARITY_TEST_TOKEN", good)
        clients = [open_client(spec) for _ in range(4)]
        for client in clients:
            client.close()
        monkeypatch.setenv("DQPARITY_TEST_TOKEN", good[:-20] + "A" * 20)
        with pytest.raises(ConnectionFailed, match="Login failed"):
            open_client(spec)


class Wrapped(OdbcClient):
    """Sends every query as a derived table, the way Spark's JDBC reader does."""

    def rows(self, sql):
        return super().rows(f"SELECT * FROM ({sql}) AS x")


@pytest.mark.parametrize("spec", [connection, warehouse_connection], ids=["database", "warehouse"])
def test_every_query_works_as_a_derived_table(spec):
    client = Wrapped(spec())
    try:
        side = SqlServerSide(client, Relation(table=("sys", "objects")), "test: side")
        check_clock(side)
        SqlServerSide.primary_keys(client, "dbo")
        tables = list(SqlServerSide.tables(client, "dbo"))
        if not is_warehouse(client):
            assert side.columns()  # the warehouse reads the catalog, which doesn't list system views
        elif tables:
            assert SqlServerSide(client, Relation(table=("dbo", tables[0])), "test: side").columns()
    finally:
        client.close()


def test_warehouse_columns_of_a_query(opened):
    query = (
        "SELECT CAST(1 AS bigint) AS a, CAST('x' AS varchar(10)) AS b, CAST(1.5 AS decimal(9,3)) AS c, "
        "CAST('2026-01-01' AS date) AS d, CAST('2026-01-01' AS datetime2(6)) AS e, CAST(1 AS bit) AS f, "
        "CAST(1.5 AS float) AS g, CAST(0x01 AS varbinary(4)) AS h, CAST('10:00' AS time(3)) AS i"
    )
    columns = opened(warehouse_connection(), query=query).columns()
    assert [c.type.native for c in columns] == [
        "bigint",
        "varchar(10)",
        "decimal(9,3)",
        "date",
        "datetime2(6)",
        "bit",
        "float",
        "varbinary(4)",
        "time(3)",
    ]


def test_warehouse_columns_of_a_table(opened):
    spec = warehouse_connection()
    client = open_client(spec)
    try:
        tables = list(SqlServerSide.tables(client, "dbo"))
        assert set(SqlServerSide.primary_keys(client, "dbo")) <= set(tables)
    finally:
        client.close()
    with pytest.raises(ConnectionFailed, match="table wasn't found"):
        opened(spec, table=("dbo", "lp_no_such_table")).columns()
    if not tables:
        pytest.skip("the warehouse has no tables in dbo")
    side = opened(spec, table=("dbo", tables[0]))
    assert side.columns()


def test_warehouse_clock_and_snapshot(opened):
    side = opened(warehouse_connection(), table=("sys", "objects"))
    check_clock(side)
    assert not side._client._connection.autocommit
