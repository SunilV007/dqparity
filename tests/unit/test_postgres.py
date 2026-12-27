import contextlib
import os
import sys
import traceback
from datetime import datetime, timedelta
from types import ModuleType, SimpleNamespace

import pytest

from dqparity.connections import base, postgres
from dqparity.connections.postgres import PostgresClient, PostgresSide
from dqparity.errors import ConfigError, ConnectionFailed, LoginFailed, Unreachable
from dqparity.model import ConnectionSpec, Family, Relation

PASSWORD = "p'w \\ =;\"ü}"
LOGIN = {"user": "reader", "password": {"env": "LP_PASSWORD"}}
SYSTEM_BUNDLE = "/etc/ssl/certs/ca-certificates.crt"


@pytest.fixture(autouse=True)
def secrets(monkeypatch):
    monkeypatch.setenv("LP_PASSWORD", PASSWORD)


@pytest.fixture(autouse=True)
def lookups(monkeypatch):
    """Every server name exists, so that no test uses the network. Holds the names looked up."""
    names = []
    monkeypatch.setattr(base.socket, "getaddrinfo", lambda host, port: names.append(host))
    return names


@pytest.fixture(autouse=True)
def files(monkeypatch):
    """The files that seem to exist, whatever this computer has."""
    existing = {SYSTEM_BUNDLE}
    monkeypatch.setattr(postgres.os.path, "isfile", lambda path: path in existing)
    return existing


def spec(**changes):
    settings = {"name": "erp", "server": "host", "database": "db", "auth": LOGIN, "type": "postgres"}
    return ConnectionSpec(**(settings | changes))


class Error(Exception):
    """An error as psycopg raises it: at query time with a SQLSTATE and the server's message apart."""

    def __init__(self, message, sqlstate=None, detail=""):
        super().__init__(f"{message}{detail}")
        self.sqlstate = sqlstate
        self.diag = SimpleNamespace(message_primary=message if sqlstate else None)


class Cursor:
    def __init__(self, connection):
        self.connection = connection
        self.description = None
        self.pgresult = None

    def __enter__(self):
        return self

    def __exit__(self, *error):
        self.connection.log.append("cursor closed")

    def execute(self, sql):
        self.connection.answer(sql)

    def stream(self, sql, size):
        self.connection.sizes.append(size)
        rows = self.connection.answer(sql)
        if isinstance(rows, Result):
            self.description = [SimpleNamespace(name=name, type_code=oid) for name, oid, _ in rows.columns]
            modifiers = [modifier for _, _, modifier in rows.columns]
            self.pgresult = SimpleNamespace(fmod=lambda i: modifiers[i])
            rows = [(None,) * len(rows.columns)]
        yield from rows


class Result:
    """The columns of a result: name, type number and modifier."""

    def __init__(self, *columns):
        self.columns = columns


class Connection:
    def __init__(self, driver):
        self.log, self.sizes, self.answers = driver.log, driver.sizes, driver.answers

    def answer(self, sql):
        self.log.append(sql)
        outcome = next((outcome for fragment, outcome in self.answers.items() if fragment in sql), [])
        if isinstance(outcome, Exception):
            raise outcome
        return outcome

    def cursor(self):
        return Cursor(self)

    @contextlib.contextmanager
    def transaction(self):
        self.log.append("savepoint")
        try:
            yield
        except BaseException:
            self.log.append("rollback to savepoint")
            raise
        self.log.append("release savepoint")

    def rollback(self):
        self.log.append("rollback")

    def close(self):
        self.log.append("close")


class Driver(ModuleType):
    """Stands in for psycopg."""

    def __init__(self, failures=(), answers=None, chunked=True):
        super().__init__("psycopg")
        self.failures = list(failures)
        self.answers = answers or {}
        self.attempts = []
        self.log = []
        self.sizes = []
        self.capabilities = SimpleNamespace(has_stream_chunked=lambda: chunked)

    def connect(self, **settings):
        self.attempts.append(settings)
        if self.failures:
            raise self.failures.pop(0)
        return Connection(self)


def install(monkeypatch, **settings):
    driver = Driver(**settings)
    monkeypatch.setitem(sys.modules, "psycopg", driver)
    return driver


def refused(reason):
    """What psycopg raises while connecting: no SQLSTATE, one long text."""
    return Error(f'connection failed: connection to server at "10.0.0.4", port 5432 failed: {reason}')


def test_connects_and_prepares_one_read_only_transaction(monkeypatch, lookups):
    driver = install(monkeypatch)
    client = PostgresClient(spec())
    assert driver.attempts == [
        {
            "host": "host",
            "port": 5432,
            "dbname": "db",
            "user": "reader",
            "password": PASSWORD,
            "connect_timeout": 30,
            "application_name": "dqparity",
            "gssencmode": "disable",
            "client_encoding": "utf8",
            "autocommit": True,
            "sslmode": "verify-full",
            "sslrootcert": SYSTEM_BUNDLE,
        }
    ]
    assert lookups == ["host"]
    assert [entry for entry in driver.log if entry != "cursor closed"] == [
        "SET lock_timeout = '30s'",
        "SET idle_in_transaction_session_timeout = 0",
        "BEGIN ISOLATION LEVEL REPEATABLE READ, READ ONLY",
    ]
    client.close()
    assert driver.log[-2:] == ["rollback", "close"]


@pytest.mark.parametrize(
    ("changes", "expected"),
    [
        ({}, {"sslmode": "verify-full", "sslrootcert": SYSTEM_BUNDLE}),
        ({"ca_file": "/certs/own.pem"}, {"sslmode": "verify-full", "sslrootcert": "/certs/own.pem"}),
        (
            {"ca_file": "/certs/own.pem", "trust_server_certificate": True},
            {"sslmode": "verify-ca", "sslrootcert": "/certs/own.pem"},
        ),
        ({"trust_server_certificate": True}, {"sslmode": "require", "sslrootcert": os.path.join(os.devnull, "none")}),
        ({"encrypt": False}, {"sslmode": "disable"}),
        ({"encrypt": False, "trust_server_certificate": True, "ca_file": "/nowhere"}, {"sslmode": "disable"}),
    ],
)
def test_tls_settings(monkeypatch, files, changes, expected):
    files.add(str(postgres.local_path("/certs/own.pem")))
    if "sslrootcert" in expected and expected["sslrootcert"] == "/certs/own.pem":
        expected = expected | {"sslrootcert": str(postgres.local_path("/certs/own.pem"))}
    driver = install(monkeypatch)
    PostgresClient(spec(**changes))
    assert {key: value for key, value in driver.attempts[0].items() if key.startswith("ssl")} == expected


def test_the_other_places_for_the_certificate_authorities(monkeypatch, files):
    driver = install(monkeypatch)
    files.clear()
    files.add("/etc/pki/tls/certs/ca-bundle.crt")
    PostgresClient(spec())
    files.clear()
    monkeypatch.setitem(sys.modules, "certifi", SimpleNamespace(where=lambda: "/site/certifi.pem"))
    PostgresClient(spec())
    assert [settings["sslrootcert"] for settings in driver.attempts] == [
        "/etc/pki/tls/certs/ca-bundle.crt",
        "/site/certifi.pem",
    ]
    monkeypatch.setitem(sys.modules, "certifi", None)
    with pytest.raises(ConfigError, match="set ca_file"):
        PostgresClient(spec())


def test_a_ca_file_that_is_not_there(monkeypatch):
    driver = install(monkeypatch)
    with pytest.raises(ConfigError, match="no file at ca_file"):
        PostgresClient(spec(ca_file="/nowhere.pem"))
    assert driver.attempts == []


def test_port_and_chunks(monkeypatch):
    driver = install(monkeypatch, chunked=False)
    PostgresClient(spec(port=6432)).rows("SELECT 1 AS n")
    assert driver.attempts[0]["port"] == 6432
    assert driver.sizes == [1]


def test_missing_driver(monkeypatch):
    monkeypatch.setitem(sys.modules, "psycopg", None)
    with pytest.raises(ConfigError, match=r'%pip install "psycopg\[binary\]"'):
        PostgresClient(spec())


@pytest.mark.parametrize("missing", [{"server": ""}, {"database": ""}])
def test_server_and_database_are_needed(monkeypatch, missing):
    driver = install(monkeypatch)
    with pytest.raises(ConfigError, match="needs server and database"):
        PostgresClient(spec(**missing))
    assert driver.attempts == []


@pytest.mark.parametrize("auth", ["entra", {"access_token": {"env": "LP_PASSWORD"}}])
def test_only_a_user_and_password_sign_in(monkeypatch, auth):
    driver = install(monkeypatch)
    with pytest.raises(ConfigError, match="user name and password"):
        PostgresClient(spec(auth=auth))
    assert driver.attempts == []


@pytest.mark.parametrize(
    "reason",
    [
        "FATAL:  sorry, too many clients already",
        "FATAL:  remaining connection slots are reserved for roles with the SUPERUSER attribute",
        'FATAL:  too many connections for role "reader"',
        "FATAL:  the database system is starting up",
        "FATAL:  the database system is not yet accepting connections",
        "Connection refused\n\tIs the server running on that host and accepting TCP/IP connections?",
        "server closed the connection unexpectedly",
    ],
)
def test_retries_what_can_pass(monkeypatch, reason):
    driver = install(monkeypatch, failures=[refused(reason)] * 2)
    waits: list[float] = []
    PostgresClient(spec(), sleep=waits.append)
    assert waits == [2.0, 4.0]
    assert len(driver.attempts) == 3


@pytest.mark.parametrize(
    "reason",
    [
        'FATAL:  password authentication failed for user "reader"',
        # Several addresses: one refuses the connection, the other the password.
        'Connection refused\nFATAL:  password authentication failed for user "reader"',
        'FATAL:  no pg_hba.conf entry for host "10.0.0.1", user "reader", database "db", no encryption',
        'FATAL:  database "db" does not exist',
        "server does not support SSL, but SSL was required",
        "connection timeout expired",
        # Several addresses: one refuses the connection, another doesn't answer.
        "Connection refused\nconnection timeout expired",
    ],
)
def test_does_not_retry_what_cannot_pass(monkeypatch, reason):
    driver = install(monkeypatch, failures=[refused(reason)])
    with pytest.raises(ConnectionFailed):
        PostgresClient(spec(), sleep=lambda wait: pytest.fail("waited"))
    assert len(driver.attempts) == 1


@pytest.mark.parametrize(
    ("message", "plain", "kind"),
    [
        ('password authentication failed for user "x"', "Login failed", LoginFailed),
        ('role "x" does not exist', "Login failed", LoginFailed),
        ("fe_sendauth: no password supplied", "Login failed", LoginFailed),
        ('LDAP authentication failed for user "x"', "Login failed", LoginFailed),
        ('role "x" is not permitted to log in', "Login failed", LoginFailed),
        ('no pg_hba.conf entry for host "h", user "u", database "d", SSL encryption', "host rules", Unreachable),
        ('pg_hba.conf rejects connection for host "h"', "host rules", Unreachable),
        ('database "d" does not exist', "database wasn't found", ConnectionFailed),
        ('permission denied for database "d"', "may not connect", ConnectionFailed),
        ("server does not support SSL, but SSL was required", "set encrypt: false", Unreachable),
        ("SSL error: certificate verify failed", "trust_server_certificate", Unreachable),
        ('root certificate file "f" does not exist', "ca_file", Unreachable),
        ("The remote certificate is invalid according to the validation procedure.", "ca_file", Unreachable),
        (
            'server certificate for "a" does not match host name "b"',
            "keep it if it is set.*add trust_server_certificate: true",
            Unreachable,
        ),
        ('permission denied for table "certificates"', "isn't allowed to read it", ConnectionFailed),
        ("permission denied for schema sales", "isn't allowed to read it", ConnectionFailed),
        ("permission denied for materialized view v", "isn't allowed to read it", ConnectionFailed),
        ('relation "sales.certificates" does not exist', "table wasn't found", ConnectionFailed),
        ('schema "s" does not exist', "table wasn't found", ConnectionFailed),
        ('column "certificate" does not exist', "column wasn't found", ConnectionFailed),
        ("sorry, too many clients already", "no free connection", ConnectionFailed),
        ("the database system is shutting down", "isn't accepting connections", Unreachable),
        ("canceling statement due to lock timeout", "waiting for a lock", ConnectionFailed),
        ("canceling statement due to statement timeout", "ran too long", ConnectionFailed),
        ("requested character too large for encoding: 65534", "UTF8 encoding", ConnectionFailed),
        ('character has no equivalent in encoding "LATIN1"', "UTF8 encoding", ConnectionFailed),
        ("server closed the connection unexpectedly", "connection to the server was lost", Unreachable),
        ("consuming input failed: SSL SYSCALL error: EOF detected", "connection to the server was lost", Unreachable),
        ("the connection is closed", "connection to the server was lost", Unreachable),
        ("terminating connection due to administrator command", "connection to the server was lost", Unreachable),
        ("Connection refused", "Couldn't reach the server", Unreachable),
        ("connection timeout expired", "Couldn't reach the server", Unreachable),
        ('could not translate host name "h" to address: x', "Couldn't reach the server", Unreachable),
        ("something else", "database reported an error", ConnectionFailed),
    ],
)
def test_failures_are_explained(monkeypatch, message, plain, kind):
    install(monkeypatch, failures=[refused(message)])
    with pytest.raises(ConnectionFailed, match=plain) as caught:
        PostgresClient(spec(), retry_waits=())
    assert type(caught.value) is kind
    assert str(caught.value).startswith("erp: ")
    # The same words from another driver or a pipeline mean the same.
    assert type(base.failure("erp", Exception(f"ERROR [42000] {message}"), PostgresSide.known)) is kind


def test_query_errors_show_the_servers_message_and_code_only(monkeypatch):
    missing = Error(
        'relation "sales.x" does not exist', "42P01", detail="\nLINE 1: SELECT 'password authentication failed'"
    )
    driver = install(monkeypatch, answers={"FROM t": missing})
    client = PostgresClient(spec())
    with pytest.raises(ConnectionFailed, match="table wasn't found") as caught:
        client.rows("SELECT * FROM t")
    assert str(caught.value).endswith('The server said: relation "sales.x" does not exist (42P01)')
    assert type(caught.value) is ConnectionFailed
    assert driver.log[-3:] == ["SELECT * FROM t", "cursor closed", "rollback to savepoint"]


def test_values_and_secrets_stay_out_of_messages_and_tracebacks(monkeypatch):
    value = Error('invalid input syntax for type integer: "Ann 4111"', "22P02", detail="\nDETAIL: Ann 4111")
    install(monkeypatch, answers={"FROM t": value})
    with pytest.raises(ConnectionFailed, match="invalid input syntax") as caught:
        PostgresClient(spec()).rows("SELECT * FROM t")
    shown = "".join(traceback.format_exception(caught.value))
    assert "Ann" not in shown and "4111" not in shown
    assert str(caught.value).endswith("(22P02)")

    install(monkeypatch, failures=[refused(f"bad option password={PASSWORD} or {PASSWORD}")])
    with pytest.raises(ConnectionFailed) as caught:
        PostgresClient(spec())
    shown = "".join(traceback.format_exception(caught.value))
    assert PASSWORD not in shown and "ü}" not in shown


def test_a_failed_setting_closes_the_connection(monkeypatch):
    driver = install(monkeypatch, answers={"BEGIN": Error("permission denied to set", "42501")})
    with pytest.raises(ConnectionFailed):
        PostgresClient(spec())
    assert driver.log[-2:] == ["rollback", "close"]


def test_each_query_runs_in_a_savepoint(monkeypatch):
    driver = install(monkeypatch, answers={"SELECT 1": [[1, "a"]]})
    client = PostgresClient(spec())
    driver.log.clear()
    assert client.rows("SELECT 1 AS n") == [(1, "a")]
    assert driver.log == ["savepoint", "SELECT 1 AS n", "cursor closed", "release savepoint"]
    assert driver.sizes == [1000]


def test_describe_query_names_types_as_the_table_columns_are(monkeypatch):
    driver = install(
        monkeypatch,
        answers={
            "LEFT JOIN": Result(("id", 23, -1), ("state", 16400, -1), ("id", 1700, 786438)),
            "format_type": [(2, "numeric(12,2)", 170000, "UTF8"), (0, "integer", 170000, "UTF8"), (1, "enum", 0, "")],
        },
    )
    client = PostgresClient(spec())
    assert client.describe_query("SELECT 1 -- note") == [
        ("id", "integer", True),
        ("state", "enum", True),
        ("id", "numeric(12,2)", True),
    ]
    queries = [entry for entry in driver.log if entry.startswith("SELECT")]
    assert queries[0] == "SELECT q.* FROM (SELECT 1 AS n) AS one LEFT JOIN (\nSELECT 1 -- note\n) AS q ON FALSE"
    assert "(0, 23::oid, -1), (1, 16400::oid, -1), (2, 1700::oid, 786438)" in queries[1]


class Client:
    """Answers queries by a fragment of their text."""

    def __init__(self, answers=None, described=()):
        self.answers = answers or {}
        self.described = list(described)
        self.queries = []

    def rows(self, sql):
        self.queries.append(sql)
        return next((rows for fragment, rows in self.answers.items() if fragment in sql), [])

    def describe_query(self, sql):
        self.queries.append(sql)
        return self.described

    def close(self):
        self.queries.append("closed")


def column(table, number, name, native, not_null=0, version=170000, encoding="UTF8"):
    return (table, number, name, native, not_null, version, encoding)


def side(client, relation):
    return PostgresSide(client, relation, "erp: x")


def test_columns_of_a_table():
    client = Client({"pg_attribute": [column("t", 3, "note", "text"), column("t", 1, "id", "bigint", 1)]})
    columns = side(client, Relation(table=("My Schema", "o'r\"d"))).columns()
    assert [(c.name, c.type.family, c.nullable) for c in columns] == [
        ("id", Family.NUMBER, False),
        ("note", Family.TEXT, True),
    ]
    assert """to_regclass('"My Schema"."o''r""d"')""" in client.queries[-1]


def test_columns_of_a_query_come_from_the_client():
    client = Client(described=[("a", "integer", True)])
    assert [c.name for c in side(client, Relation(query="SELECT 1 AS a")).columns()] == ["a"]
    assert client.queries == ["SELECT 1 AS a"]


def test_a_missing_table():
    with pytest.raises(ConnectionFailed, match=r'erp: x: The table wasn\'t found.*"sales\.nope"'):
        side(Client(), Relation(table=("sales", "nope"))).columns()


@pytest.mark.parametrize(
    ("answer", "message"),
    [
        (column("t", 1, "id", "integer", version=110022), "PostgreSQL 12 or later"),
        (column("t", 1, "id", "integer", encoding="SQL_ASCII"), "UTF8 encoding, and this one uses SQL_ASCII"),
    ],
)
def test_an_old_server_or_another_encoding(answer, message):
    client = Client({"pg_attribute": [answer]})
    with pytest.raises(ConfigError, match=message):
        side(client, Relation(table=("t",))).columns()


def test_the_version_check_also_covers_queries(monkeypatch):
    install(monkeypatch, answers={"LEFT JOIN": Result(("a", 23, -1)), "format_type": [(0, "integer", 90624, "UTF8")]})
    with pytest.raises(ConfigError, match="PostgreSQL 12"):
        PostgresClient(spec()).describe_query("SELECT 1 AS a")


def test_tables_of_a_schema():
    client = Client(
        {"pg_attribute": [column("b", 1, "id", "integer"), column("a", 2, "y", "text"), column("a", 1, "x", "date")]}
    )
    tables = PostgresSide.tables(client, '"My Schema"')
    assert {name: [c.name for c in columns] for name, columns in tables.items()} == {"a": ["x", "y"], "b": ["id"]}
    assert "n.nspname = 'My Schema' AND c.relkind IN ('r', 'p', 'f') AND NOT c.relispartition" in client.queries[0]
    assert len(client.queries) == 1


def test_primary_keys_of_a_schema():
    client = Client({"indisprimary": [("b", 1, "id"), ("a", 2, "y"), ("a", 1, "x")]})
    assert PostgresSide.primary_keys(client, "sales") == {"a": ["x", "y"], "b": ["id"]}
    assert "n.nspname = 'sales'" in client.queries[0]
    assert len(client.queries) == 1


@pytest.mark.parametrize("method", [PostgresSide.tables, PostgresSide.primary_keys])
def test_a_schema_has_no_database(method):
    with pytest.raises(ConfigError, match="schema's name only"):
        method(Client(), "db.sales")


def test_clock_and_close():
    client = Client({"clock_timestamp": [("2026-03-29T03:30:00.123456", "2026-03-28T22:00:00.123457")]})
    opened = side(client, Relation(table=("t",)))
    now = opened.now()
    assert now.utcoffset() == timedelta(hours=5, minutes=30)
    assert now.replace(tzinfo=None) == datetime(2026, 3, 29, 3, 30, 0, 123456)
    opened.close()
    assert client.queries[-1] == "closed"
    assert opened.dialect.name == "postgres"
