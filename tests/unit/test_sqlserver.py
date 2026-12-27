import hashlib
import socket
import struct
import sys
import traceback
import uuid
from datetime import date, datetime, time, timedelta
from decimal import Decimal
from types import ModuleType, SimpleNamespace
from typing import Any

import pytest

from dqparity.connections import base, sqlserver
from dqparity.connections.base import UnityClient
from dqparity.connections.sqlserver import (
    FAILURES,
    JdbcClient,
    OdbcClient,
    SqlServerSide,
    jdbc_url,
)
from dqparity.errors import ConfigError, ConnectionFailed, LoginFailed, Unreachable
from dqparity.model import ConnectionSpec, Family, Relation

SPEC = ConnectionSpec("erp", server="host.example", database="erp", auth={"access_token": {"env": "LP_TOKEN"}})
TOKEN = "eyJ-very-secret-token"
LOGIN = {"user": "reader", "password": {"env": "LP_PASSWORD"}}
PASSWORD = "p}w;d=1"


@pytest.fixture(autouse=True)
def secrets(monkeypatch):
    monkeypatch.setenv("LP_TOKEN", TOKEN)
    monkeypatch.setenv("LP_PASSWORD", PASSWORD)


@pytest.fixture(autouse=True)
def lookups(monkeypatch):
    """Every server name exists, so that no test uses the network. Holds the names looked up."""
    names = []
    monkeypatch.setattr(base.socket, "getaddrinfo", lambda host, port: names.append(host))
    return names


def spec(**changes):
    settings: dict[str, Any] = {"name": "erp", "server": "host", "database": "db"}
    return ConnectionSpec(**(settings | changes))


class Cursor:
    def __init__(self, connection):
        self.connection = connection

    def execute(self, sql):
        self.connection.log.append(sql)
        for fragment, outcome in self.connection.answers.items():
            if fragment in sql:
                if isinstance(outcome, Exception):
                    raise outcome
                self.result = outcome
                self.description = outcome
                return
        self.result = self.description = []

    def fetchall(self):
        return self.result

    def close(self):
        pass


class Connection:
    def __init__(self, log, answers):
        self.log, self.answers = log, answers

    @property
    def autocommit(self):
        return self._autocommit

    @autocommit.setter
    def autocommit(self, value):
        self._autocommit = value
        self.log.append(f"autocommit={value}")

    def cursor(self):
        return Cursor(self)

    def rollback(self):
        self.log.append("rollback")

    def close(self):
        self.log.append("close")


class Driver(ModuleType):
    """Stands in for pyodbc."""

    def __init__(self, failures=(), answers=None):
        super().__init__("pyodbc")
        self.failures = list(failures)
        self.answers = {"EngineEdition": [(5,)], "snapshot_isolation_state": [(1,)]} | (answers or {})
        self.attempts = []
        self.log = []

    def drivers(self):
        return ["SQL Server", "ODBC Driver 17 for SQL Server", "ODBC Driver 18 for SQL Server"]

    def connect(self, connection_string, **options):
        self.attempts.append((connection_string, options))
        if self.failures:
            raise self.failures.pop(0)
        connection = Connection(self.log, self.answers)
        connection._autocommit = options["autocommit"]
        return connection


def error(message, state="HY000"):
    return Exception(state, f"[{state}] [Microsoft][ODBC Driver 18 for SQL Server][SQL Server]{message}")


def install(monkeypatch, **settings):
    driver = Driver(**settings)
    monkeypatch.setitem(sys.modules, "pyodbc", driver)
    return driver


@pytest.mark.parametrize(
    ("server", "port", "expected"),
    [
        ("host", None, ("host", None)),
        ("host,1500", None, ("host", 1500)),
        ("tcp:host.database.windows.net,1433", None, ("host.database.windows.net", 1433)),
        ("host\\inst", None, ("host\\inst", None)),
        ("host\\inst", 1500, ("host\\inst", 1500)),
        ("host, 1500", 1500, ("host", 1500)),
    ],
)
def test_server_address(server, port, expected):
    assert sqlserver._server_address(spec(server=server, port=port)) == expected


@pytest.mark.parametrize(("server", "port"), [("host,abc", None), ("host,1500", 1433)])
def test_bad_port(server, port):
    with pytest.raises(ConfigError, match="one port number"):
        sqlserver._server_address(spec(server=server, port=port))


def test_jdbc_url():
    assert jdbc_url(spec(server="host,1500")) == (
        "jdbc:sqlserver://host:1500;databaseName=db;encrypt=true;trustServerCertificate=false;"
        "loginTimeout=30;applicationName=dqparity"
    )


def test_jdbc_url_escapes_special_characters():
    url = jdbc_url(spec(server="h\\i", database="a;b}c", read_only_replica=True, trust_server_certificate=True))
    assert url.startswith("jdbc:sqlserver://h\\i;databaseName={a;b}}c};")
    assert url.endswith("applicationIntent=ReadOnly")
    assert "trustServerCertificate=true" in url


def test_connects_with_a_token_and_reads_from_one_snapshot(monkeypatch):
    driver = install(monkeypatch)
    client = OdbcClient(SPEC)
    ((connection_string, options),) = driver.attempts
    assert connection_string == (
        "Driver={ODBC Driver 18 for SQL Server};APP={dqparity};Server={host.example};Database={erp};"
        f"Description={{{hashlib.sha256(TOKEN.encode()).hexdigest()[:16]}}};Encrypt=yes;TrustServerCertificate=no;"
    )
    encoded = TOKEN.encode("utf-16-le")
    assert options["attrs_before"] == {1256: struct.pack("<I", len(encoded)) + encoded}
    assert options["autocommit"] is True and options["timeout"] == 30
    assert [entry for entry in driver.log if entry.startswith(("SET", "autocommit"))] == [
        "SET LOCK_TIMEOUT 30000",
        "SET DEADLOCK_PRIORITY LOW",
        "SET TRANSACTION ISOLATION LEVEL SNAPSHOT",
        "autocommit=False",
    ]
    client.close()
    assert driver.log[-2:] == ["rollback", "close"]


def test_the_connection_pool_keeps_different_tokens_apart(monkeypatch):
    driver = install(monkeypatch)
    for token in ("first-token", "second-token", "first-token"):
        monkeypatch.setenv("LP_TOKEN", token)
        OdbcClient(SPEC)
    first, second, again = (connection_string for connection_string, _ in driver.attempts)
    assert first == again != second
    assert "first-token" not in first


def test_login_and_read_only_replica(monkeypatch):
    driver = install(monkeypatch)
    OdbcClient(spec(auth=LOGIN, port=1500, read_only_replica=True))
    ((connection_string, options),) = driver.attempts
    assert "Server={host,1500};" in connection_string
    assert "UID={reader};PWD={p}}w;d=1};" in connection_string
    assert connection_string.endswith("ApplicationIntent=ReadOnly;")
    assert "attrs_before" not in options
    assert "Description" not in connection_string


@pytest.mark.parametrize(
    "answers",
    [
        {"snapshot_isolation_state": [(0,)]},
        {"snapshot_isolation_state": error("The SELECT permission was denied. (229)")},
        {"ISOLATION LEVEL": error("Permission denied. (297)")},
    ],
)
def test_carries_on_without_a_snapshot(monkeypatch, answers):
    answers["LOCK_TIMEOUT"] = error("Not allowed. (297)")
    driver = install(monkeypatch, answers=answers)
    OdbcClient(SPEC)
    assert "autocommit=False" not in driver.log
    assert "SET DEADLOCK_PRIORITY LOW" in driver.log


def test_the_snapshot_setting_is_found_by_the_databases_name(monkeypatch):
    driver = install(monkeypatch)
    OdbcClient(SPEC)
    (query,) = [entry for entry in driver.log if "sys.databases" in entry]
    assert "name = DB_NAME()" in query
    assert not any("DB_ID(" in entry for entry in driver.log)


@pytest.mark.parametrize(
    ("message", "expected"),
    [
        ("Login failed for user 'x'. (18456)", LoginFailed),
        ('Cannot open database "x" requested by the login. The login failed. (4060)', ConnectionFailed),
        ("Client with IP address '1.2.3.4' is not allowed to access the server. (40615)", Unreachable),
        ("Login timeout expired (0)", Unreachable),
    ],
)
def test_a_refused_sign_in_and_an_unreachable_server_are_told_apart(monkeypatch, message, expected):
    install(monkeypatch, failures=[error(message)] * 2)
    with pytest.raises(ConnectionFailed) as odbc:
        OdbcClient(SPEC, sleep=lambda wait: None)
    with pytest.raises(ConnectionFailed) as jdbc:
        JdbcClient(SPEC, JdbcSpark(failure=RuntimeError(message))).rows("SELECT 1 AS n")
    assert type(odbc.value) is expected and type(jdbc.value) is expected


def test_a_warehouse_needs_no_database_setting_for_snapshot(monkeypatch):
    driver = install(monkeypatch, answers={"EngineEdition": [(11,)]})
    OdbcClient(SPEC)
    assert "autocommit=False" in driver.log
    assert not any("sys.databases" in entry for entry in driver.log)


def test_retries_a_sleeping_database(monkeypatch):
    sleeping = error("Database 'erp' is not currently available. (40613) (SQLDriverConnect)")
    driver = install(monkeypatch, failures=[sleeping, sleeping])
    waits: list[float] = []
    OdbcClient(SPEC, sleep=waits.append)
    assert waits == [2.0, 4.0]
    assert len(driver.attempts) == 3


def test_a_refused_token_is_tried_once_more(monkeypatch):
    refused = error("Could not login because the authentication failed. (18456)")
    driver = install(monkeypatch, failures=[refused])
    waits: list[float] = []
    OdbcClient(SPEC, sleep=waits.append)
    assert waits == [2.0] and len(driver.attempts) == 2
    driver = install(monkeypatch, failures=[refused] * 3)
    with pytest.raises(LoginFailed):
        OdbcClient(SPEC, sleep=waits.append)
    assert len(driver.attempts) == 2


def test_a_refused_password_is_never_tried_again(monkeypatch):
    driver = install(monkeypatch, failures=[error("Login failed for user 'x'. (18456)")])
    with pytest.raises(LoginFailed):
        OdbcClient(spec(auth=LOGIN), sleep=lambda wait: None)
    assert len(driver.attempts) == 1


def test_gives_up_after_the_last_wait(monkeypatch):
    install(monkeypatch, failures=[error("TCP Provider: timed out. (10060)", "08001")] * 3)
    waits: list[float] = []
    with pytest.raises(ConnectionFailed, match="Couldn't reach the server"):
        OdbcClient(SPEC, retry_waits=(1, 1), sleep=waits.append)
    assert waits == [1, 1]


def test_gives_up_sooner_when_every_attempt_takes_a_minute(monkeypatch):
    driver = install(monkeypatch, failures=[error("TCP Provider: timed out. (10060)", "08001")] * 6)
    clock = iter(range(0, 1000, 60))
    monkeypatch.setattr(base.time, "monotonic", lambda: float(next(clock)))
    with pytest.raises(ConnectionFailed, match="Couldn't reach the server"):
        OdbcClient(SPEC, sleep=lambda wait: None)
    assert len(driver.attempts) == 2


@pytest.mark.parametrize(
    ("message", "plain"),
    [
        ("Login failed for user 'x'. (18456)", "Login failed"),
        ('Cannot open database "x" requested by the login. The login failed. (4060)', "database wasn't found"),
        ('Cannot open server "x" requested by the login. The login failed. (40532)', "database wasn't found"),
        ("Client with IP address '1.2.3.4' is not allowed to access the server. (40615)", "firewall"),
        ("Login timeout expired (0)", "Couldn't reach the server"),
        ("Invalid object name 'dbo.x'. (208)", "table wasn't found"),
        ("Lock request time out period exceeded. (1222)", "waiting for a lock"),
        ("Snapshot isolation transaction failed ... has been modified by a DDL statement (3961)", "definition changed"),
        ("Divide by zero error encountered. (8134)", "database reported an error"),
    ],
)
def test_failures_are_explained_and_keep_the_engine_message(monkeypatch, message, plain):
    driver = install(monkeypatch, failures=[error(message)])
    with pytest.raises(ConnectionFailed, match=plain) as caught:
        OdbcClient(spec(auth=LOGIN), sleep=lambda wait: None)
    assert str(caught.value).startswith("erp: ")
    assert message in str(caught.value)
    assert len(driver.attempts) == 1


@pytest.mark.parametrize("auth", [SPEC.auth, LOGIN])
def test_secrets_stay_out_of_messages_and_tracebacks(monkeypatch, auth):
    leaky = error(f"Login failed. token={TOKEN};PWD={{p}}}}w;d=1}};Password={PASSWORD} (18456)")
    install(monkeypatch, failures=[leaky] * 2)
    with pytest.raises(ConnectionFailed) as caught:
        OdbcClient(spec(auth=auth))
    shown = "".join(traceback.format_exception(caught.value))
    secret = TOKEN if auth == SPEC.auth else PASSWORD
    assert secret not in shown
    assert "w;d" not in str(caught.value)


def test_query_errors_are_explained(monkeypatch):
    install(monkeypatch, answers={"FROM missing": error("Invalid object name 'missing'. (208)")})
    with pytest.raises(ConnectionFailed, match="table wasn't found"):
        OdbcClient(SPEC).rows("SELECT * FROM missing")


def test_a_row_value_quoted_by_the_engine_is_not_shown(monkeypatch):
    message = "Conversion failed when converting the nvarchar value 'O'Brien 4111' to data type int. (245)"
    install(monkeypatch, answers={"FROM t": error(message, "22018")})
    with pytest.raises(ConnectionFailed, match="nvarchar value") as caught:
        OdbcClient(SPEC).rows("SELECT * FROM t")
    shown = "".join(traceback.format_exception(caught.value))
    assert "Brien" not in shown and "4111" not in shown


def test_a_missing_table_keeps_its_name(monkeypatch):
    install(monkeypatch, answers={"FROM t": error("Invalid object name 'sales.x'. (208)")})
    with pytest.raises(ConnectionFailed, match=r"Invalid object name 'sales\.x'"):
        OdbcClient(SPEC).rows("SELECT * FROM t")


def fail_lookups(monkeypatch, code):
    def fail(host, port):
        raise socket.gaierror(code, "lookup failed")

    monkeypatch.setattr(base.socket, "getaddrinfo", fail)


def test_a_server_that_does_not_exist_is_reported_at_once(monkeypatch):
    driver = install(monkeypatch)
    read = []
    for name in ("sql_login", "sql_token"):
        monkeypatch.setattr(sqlserver, name, read.append)
    fail_lookups(monkeypatch, socket.EAI_NONAME)
    with pytest.raises(ConfigError, match=r"^erp: No server named typo\.example can be found") as caught:
        OdbcClient(spec(server="typo.example", auth=LOGIN))
    assert caught.value.__suppress_context__
    assert driver.attempts == [] and read == []


def test_a_lookup_that_cannot_tell_leaves_it_to_the_driver(monkeypatch):
    driver = install(monkeypatch)
    fail_lookups(monkeypatch, socket.EAI_AGAIN)
    OdbcClient(SPEC)
    assert len(driver.attempts) == 1


@pytest.mark.parametrize(
    ("server", "looked_up"),
    [
        ("(local)", []),
        (".", []),
        ("(localdb)\\MSSQLLocalDB", []),
        ("::1", []),
        ("host\\instance", ["host"]),
        ("host,1433", ["host"]),
        ("tcp:10.0.0.4,1433", ["10.0.0.4"]),
    ],
)
def test_only_names_and_addresses_are_looked_up(monkeypatch, lookups, server, looked_up):
    install(monkeypatch)
    OdbcClient(spec(server=server, auth=LOGIN))
    assert lookups == looked_up


def test_no_driver(monkeypatch):
    monkeypatch.setitem(sys.modules, "pyodbc", None)
    monkeypatch.setitem(sys.modules, "mssql_python", None)
    assert sqlserver.find_odbc() is None
    with pytest.raises(ConfigError, match="no ODBC driver"):
        OdbcClient(SPEC)


def test_uses_mssql_python_without_the_settings_it_reserves(monkeypatch):
    driver = Driver()
    monkeypatch.setitem(sys.modules, "pyodbc", None)
    monkeypatch.setitem(sys.modules, "mssql_python", driver)
    OdbcClient(SPEC)
    ((connection_string, options),) = driver.attempts
    assert connection_string.startswith("Server={host.example};")
    assert not any(keyword in connection_string for keyword in ("Driver", "APP=", "Description"))
    assert "timeout" not in options


def test_describe_query_names_native_types(monkeypatch):
    def column(name, kind, size=0, precision=0, scale=0, nullable=True):
        return (name, kind, None, size, precision, scale, nullable)

    description = [
        column("a", bool, nullable=False),
        column("b", int, precision=3),
        column("c", int, precision=10),
        column("d", int, precision=19),
        column("e", Decimal, precision=18, scale=2),
        column("f", float, precision=53),
        column("g", float, precision=24),
        column("h", date),
        column("i", datetime, scale=6),
        column("j", time, scale=3),
        column("k", str, size=50),
        column("l", str, size=0),
        column("m", bytearray, size=8),
        column("n", uuid.UUID),
    ]
    driver = install(monkeypatch, answers={"SELECT TOP 0": description})
    described = OdbcClient(SPEC).describe_query("SELECT 1 AS a -- note")
    assert driver.log[-1] == "SELECT TOP 0 * FROM (\nSELECT 1 AS a -- note\n) AS q"
    assert [native for _, native, _ in described] == [
        "bit",
        "tinyint",
        "int",
        "bigint",
        "decimal(18,2)",
        "float",
        "real",
        "date",
        "datetime2(6)",
        "time(3)",
        "varchar(50)",
        "varchar(max)",
        "varbinary(8)",
        "uniqueidentifier",
    ]
    assert described[0] == ("a", "bit", False)


class Client:
    """Answers queries by a fragment of their text."""

    def __init__(self, answers, edition=5):
        self.answers = {"EngineEdition": [(edition,)]} | answers
        self.queries = []

    def rows(self, sql):
        self.queries.append(sql)
        return next((rows for fragment, rows in self.answers.items() if fragment in sql), [])

    def describe_query(self, sql):
        return [("total", "int", True)]

    def close(self):
        self.queries.append("closed")


def side(client, relation):
    return SqlServerSide(client, relation, "erp: x")


def test_columns_of_a_table():
    client = Client(
        {
            "dm_exec_describe_first_result_set": [
                (2, "amount", "decimal(18,2)", 1, None, None),
                (1, "id", "int", 0, None, None),
            ]
        }
    )
    columns = side(client, Relation(table=("sales", "o'rders]"))).columns()
    assert [(c.name, c.type.family, c.type.scale, c.nullable) for c in columns] == [
        ("id", Family.NUMBER, 0, False),
        ("amount", Family.NUMBER, 2, True),
    ]
    assert "N'SELECT * FROM [sales].[o''rders]]]'" in client.queries[-1]


def test_columns_of_a_query_are_described_from_its_text():
    client = Client({"dm_exec_describe": [(1, "a", "nvarchar(5)", 1, None, None)]})
    side(client, Relation(query="SELECT 'x' AS a")).columns()
    assert "N'SELECT ''x'' AS a'" in client.queries[-1]


def test_a_wrong_table_name_is_reported():
    client = Client({"dm_exec_describe": [(None, None, None, None, 208, "Invalid object name 'nope'.")]})
    with pytest.raises(ConnectionFailed, match="erp: x: The table wasn't found"):
        side(client, Relation(table=("nope",))).columns()


def test_an_unnamed_column_is_reported():
    client = Client({"dm_exec_describe": [(1, None, "int", 0, None, None)]})
    with pytest.raises(ConfigError, match="needs a name"):
        side(client, Relation(query="SELECT 1")).columns()


def test_columns_of_a_warehouse_table_come_from_the_catalog():
    catalog = [
        ("t", 3, "note", "nvarchar", 100, 0, 0, 1),
        ("t", 1, "amount", "decimal", 9, 18, 2, 0),
        ("t", 2, "code", "varchar", 50, 0, 0, 1),
        ("t", 4, "at", "datetime2", 8, 26, 6, 1),
        ("t", 5, "text", "varchar", -1, 0, 0, 1),
        ("t", 6, "id", "bigint", 8, 19, 0, 1),
    ]
    client = Client({"sys.types": catalog}, edition=11)
    columns = side(client, Relation(table=("other", "dbo", "t"))).columns()
    assert [c.type.native for c in columns] == [
        "decimal(18,2)",
        "varchar(50)",
        "nvarchar(50)",
        "datetime2(6)",
        "varchar(max)",
        "bigint",
    ]
    assert "JOIN [other].sys.columns" in client.queries[-1]
    assert "OBJECT_ID(N'[other].[dbo].[t]')" in client.queries[-1]


def test_a_missing_warehouse_table():
    with pytest.raises(ConnectionFailed, match="table wasn't found"):
        side(Client({}, edition=11), Relation(table=("dbo", "nope"))).columns()


def test_columns_of_a_warehouse_query_come_from_the_driver():
    columns = side(Client({}, edition=11), Relation(query="SELECT 1 AS total")).columns()
    assert [c.name for c in columns] == ["total"]


@pytest.mark.parametrize(
    ("local", "utc", "offset"),
    [
        ("2026-03-29T03:30:00.1234567", "2026-03-28T22:00:00.1234560", timedelta(hours=5, minutes=30)),
        ("2026-01-01T00:00:00", "2026-01-01T08:00:00.0000001", timedelta(hours=-8)),
    ],
)
def test_clock_has_the_servers_offset(local, utc, offset):
    now = side(Client({"SYSDATETIME": [(local, utc)]}), Relation(table=("t",))).now()
    assert now.utcoffset() == offset
    assert now.replace(tzinfo=None) == datetime.fromisoformat(local)


def test_primary_keys_and_tables_of_a_schema():
    client = Client(
        {
            "is_primary_key": [("b", 1, "id"), ("a", 2, "y"), ("a", 1, "x")],
            "sys.types": [
                ("b", 1, "id", "int", 4, 10, 0, 0),
                ("a", 2, "y", "datetime2", 8, 27, 7, 1),
                ("a", 1, "x", "nvarchar", 40, 0, 0, 0),
            ],
        }
    )
    assert SqlServerSide.primary_keys(client, "[my schema]") == {"a": ["x", "y"], "b": ["id"]}
    assert "s.name = N'my schema'" in client.queries[-1]
    tables = SqlServerSide.tables(client, "other.dbo")
    assert {name: [(c.name, c.type.native, c.nullable) for c in columns] for name, columns in tables.items()} == {
        "a": [("x", "nvarchar(20)", False), ("y", "datetime2(7)", True)],
        "b": [("id", "int", False)],
    }
    assert "FROM [other].sys.objects" in client.queries[-1] and "s.name = N'dbo'" in client.queries[-1]


def test_side_passes_queries_and_close_to_the_client():
    client = Client({"SELECT 1": [(1,)]})
    opened = side(client, Relation(table=("t",)))
    assert opened.rows("SELECT 1") == [(1,)]
    opened.close()
    assert client.queries[-1] == "closed"
    assert opened.version is None and opened.dialect.name


class Spark:
    """Records what would be sent to the database."""

    def __init__(self, result=(), failure=None):
        self.options = []
        self.statements = []
        self.result, self.failure = result, failure
        self.read = SimpleNamespace(format=lambda name: self)

    def load(self):
        return self

    def sql(self, statement):
        self.statements.append(statement)
        return self

    def collect(self):
        if self.failure:
            raise self.failure
        return list(self.result)


class JdbcSpark(Spark):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.read = SimpleNamespace(format=lambda name: SimpleNamespace(options=self._remember))

    def _remember(self, **options):
        self.options.append(options)
        return self


def test_jdbc_sends_the_query_with_a_token():
    spark = JdbcSpark(result=[[1, "a"]])
    assert JdbcClient(SPEC, spark).rows("SELECT 1 AS a") == [(1, "a")]
    options = spark.options[0]
    assert options["query"] == "SELECT 1 AS a"
    assert options["accessToken"] == TOKEN
    assert options["driver"] == "com.microsoft.sqlserver.jdbc.SQLServerDriver"
    assert "user" not in options


def test_jdbc_signs_in_with_a_login_and_hides_it_in_errors():
    failure = RuntimeError(
        f"An error occurred while calling o1.load.\n: SQLServerException: Login failed {PASSWORD}\n\tat com.x(Y.java)"
    )
    spark = JdbcSpark(failure=failure)
    with pytest.raises(ConnectionFailed, match="Login failed") as caught:
        JdbcClient(spec(auth=LOGIN), spark).rows("SELECT 1 AS a")
    assert spark.options[0]["user"] == "reader"
    assert PASSWORD not in "".join(traceback.format_exception(caught.value))
    assert "com.x" not in str(caught.value)


def test_unity_wraps_the_query_as_spark_text():
    spark = Spark(result=[(1,)])
    client = UnityClient(spec(unity_connection="erp_conn"), spark, FAILURES)
    assert client.rows("SELECT N'it''s\\' AS a") == [(1,)]
    assert spark.statements == [
        "SELECT * FROM remote_query('erp_conn', database => 'db', query => 'SELECT N\\'it\\'\\'s\\\\\\' AS a')"
    ]


@pytest.mark.parametrize(
    ("said", "told"),
    [
        (
            "[UNRESOLVABLE_TABLE_VALUED_FUNCTION] Could not resolve `remote_query` to a table-valued function. "
            "SQLSTATE: 42883; line 1 pos 14",
            "Use Databricks Runtime 18 LTS or later",
        ),
        (
            "[INSUFFICIENT_PERMISSIONS] PERMISSION_DENIED: User does not have USE CONNECTION on Connection 'erp_conn'.",
            "Ask its owner for USE CONNECTION on it",
        ),
        (
            "[CONNECTION_NOT_FOUND] Cannot execute this command because the connection name `erp_conn` was not found.",
            "Check unity_connection",
        ),
        (
            "[FAILED_JDBC.CONNECTION] Failed JDBC jdbc:mysql: on the operation: Failed to connect to the database.",
            "A server that offers no encrypted connections is one cause",
        ),
        ("com.microsoft.sqlserver.jdbc.SQLServerException: Invalid object name 'dbo.x'.", "The table wasn't found"),
    ],
)
def test_unity_explains_what_databricks_refuses(said, told):
    class Refusing:
        def sql(self, query):
            raise RuntimeError(said)

    with pytest.raises(ConnectionFailed, match=told):
        UnityClient(spec(unity_connection="erp_conn"), Refusing(), FAILURES).rows("SELECT 1 AS n")


def test_unity_needs_a_database():
    with pytest.raises(ConfigError, match="database"):
        UnityClient(spec(unity_connection="c", database=""), Spark(), FAILURES)


@pytest.mark.parametrize(
    "make", [lambda: JdbcClient(SPEC, None), lambda: UnityClient(spec(unity_connection="c"), None, FAILURES)]
)
def test_spark_clients_ask_for_a_view_instead_of_describing_a_query(make):
    client = make()
    with pytest.raises(ConfigError, match="Create a view"):
        client.describe_query("SELECT 1 AS a")
    client.close()
