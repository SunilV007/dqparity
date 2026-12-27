"""The PostgreSQL client and side against real servers.

Everything is created in schemas, roles and databases of its own, which are dropped at the end. The TLS tests also
need DQPARITY_TEST_POSTGRES_TLS: the settings of a server with TLS only, as JSON, plus "ca_file" (its authority),
"other_ca_file" (another one) and "other_host" (an address of the server that its certificate doesn't name).
"""

from __future__ import annotations

import json
import os
import socket
import traceback
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest

from dqparity.connections.postgres import PostgresClient, PostgresSide
from dqparity.errors import ConfigError, ConnectionFailed, LoginFailed, Unreachable
from dqparity.model import ConnectionSpec, Family, Relation

pytestmark = pytest.mark.live

_PASSWORD = "LP_PG_LIVE_PASSWORD"

# Column name, declared type and the name the connection must report for it.
TYPES = (
    ("small", "smallint", "smallint"),
    ("whole", "integer NOT NULL", "integer"),
    ("big", "bigint", "bigint"),
    ("serial_no", "serial", "integer"),
    ("exact", "numeric(18,4)", "numeric(18,4)"),
    ("any_number", "numeric", "numeric"),
    ("cash", "money", "money"),
    ("single", "real", "real"),
    ("twice", "double precision", "double precision"),
    ("flag", "boolean", "boolean"),
    ("short_text", "varchar(50)", "character varying(50)"),
    ("open_text", "varchar", "character varying"),
    ("padded", "char(3)", "character(3)"),
    ("one", "char", "character(1)"),
    ("long_text", "text", "text"),
    ("identifier", "name", "name"),
    ("day", "date", "date"),
    ("at_time", "time(3)", "time(3) without time zone"),
    ("zoned_time", "timetz", "time with time zone"),
    ("made", "timestamp", "timestamp without time zone"),
    ("seen", "timestamptz(3)", "timestamp(3) with time zone"),
    ("span", "interval", "interval"),
    ("ref", "uuid", "uuid"),
    ("blob", "bytea", "bytea"),
    ("doc", "json", "json"),
    ("doc_b", "jsonb", "jsonb"),
    ("markup", "xml", "xml"),
    ("address", "inet", "inet"),
    ("bits", "bit(4)", "bit(4)"),
    ("list", "integer[]", "integer[]"),
    ("place", "point", "point"),
    ("state", "{schema}.mood", "enum"),
    ("price", "{schema}.price", "numeric(12,2)"),
    ("deep_price", "{schema}.sale_price", "numeric(12,2)"),
    ("code", "{schema}.code", "character(5)"),
    ("moody", "{schema}.a_mood", "enum"),
    ("doubled", "integer GENERATED ALWAYS AS (whole * 2) STORED", "integer"),
    ("numbered", "integer GENERATED ALWAYS AS IDENTITY", "integer"),
)


def login(settings, **changes) -> ConnectionSpec:
    """A connection to a test server, which has no TLS unless the changes say so."""
    os.environ[_PASSWORD] = changes.pop("password", settings["password"])
    values = {
        "server": settings["host"],
        "port": settings["port"],
        "database": settings["database"],
        "auth": {"user": changes.pop("user", settings["user"]), "password": {"env": _PASSWORD}},
        "encrypt": False,
        "type": "postgres",
    }
    return ConnectionSpec("test", **(values | changes))


@pytest.fixture(autouse=True)
def no_leftover_password():
    yield
    os.environ.pop(_PASSWORD, None)


class Opened:
    """Opens clients and sides and closes them after the test."""

    def __init__(self, server):
        self.server = server
        self.clients = []

    def client(self, **changes) -> PostgresClient:
        self.clients.append(PostgresClient(login(self.server.settings, **changes), retry_waits=()))
        return self.clients[-1]

    def side(self, table=None, query=None, **changes) -> PostgresSide:
        return PostgresSide(self.client(**changes), Relation(table=table, query=query), "test: side")


@pytest.fixture
def opened(postgres):
    opener = Opened(postgres)
    yield opener
    for client in opener.clients:
        client.close()


class Schema:
    def __init__(self):
        self.name = f"pgc_{uuid4().hex[:10]}"
        self.odd = f"My Schema {uuid4().hex[:6]}"
        self.role = f"{self.name}_role"
        self.role_password = uuid4().hex


@pytest.fixture(scope="module")
def schema(postgres):
    made = Schema()
    s, run = made.name, postgres.execute
    run(f"CREATE SCHEMA {s}")
    run(f'CREATE SCHEMA "{made.odd}"')
    run(f"CREATE TYPE {s}.mood AS ENUM ('sad', 'ok')")
    run(f"CREATE DOMAIN {s}.price AS numeric(12,2)")
    run(f"CREATE DOMAIN {s}.sale_price AS {s}.price CHECK (VALUE > 0)")
    run(f"CREATE DOMAIN {s}.code AS char(5)")
    run(f"CREATE DOMAIN {s}.a_mood AS {s}.mood")
    declared = ", ".join(f"{name} {kind.format(schema=s)}" for name, kind, _ in TYPES)
    run(f"CREATE TABLE {s}.types (gone text, {declared})")
    run(f"ALTER TABLE {s}.types DROP COLUMN gone")
    run(f"CREATE VIEW {s}.a_view AS SELECT whole, exact, price, state FROM {s}.types")
    run(f"CREATE MATERIALIZED VIEW {s}.a_copy AS SELECT whole, exact, price, state FROM {s}.types")
    run(
        f"CREATE TABLE {s}.parted (region int, id bigint, note text, PRIMARY KEY (id, region) INCLUDE (note)) "
        "PARTITION BY LIST (region)"
    )
    run(f"CREATE TABLE {s}.parted_1 PARTITION OF {s}.parted FOR VALUES IN (1)")
    run(f"CREATE TABLE {s}.lines (a int, b int, c int, PRIMARY KEY (c, a))")
    run(f"CREATE TABLE {s}.plain (id int)")
    run(f"INSERT INTO {s}.plain VALUES (1), (2)")
    run(f'CREATE TABLE "{made.odd}"."Or""der s" ("Id" int PRIMARY KEY, "a ""b""" text, "Größe" int)')
    run(f"CREATE ROLE {made.role} LOGIN PASSWORD '{made.role_password}'")
    run(f"GRANT USAGE ON SCHEMA {s} TO {made.role}")
    yield made
    run(f"DROP SCHEMA {s} CASCADE")
    run(f'DROP SCHEMA "{made.odd}" CASCADE')
    run(f"DROP ROLE {made.role}")


def natives(columns):
    return [(column.name, column.type.native) for column in columns]


def test_columns_of_a_table(schema, opened):
    columns = opened.side(table=(schema.name, "types")).columns()
    assert natives(columns) == [(name, expected) for name, _, expected in TYPES]
    by_name = {column.name: column for column in columns}
    assert not by_name["whole"].nullable and not by_name["numbered"].nullable and by_name["small"].nullable
    assert by_name["state"].type.family is Family.TEXT
    assert by_name["deep_price"].type.family is Family.NUMBER and by_name["deep_price"].type.scale == 2
    assert by_name["seen"].type.instant and not by_name["made"].type.instant


def test_columns_of_a_query_have_the_same_type_names(schema, opened):
    side = opened.side(query=f"SELECT * FROM {schema.name}.types")
    columns = side.columns()
    assert natives(columns) == [(name, expected) for name, _, expected in TYPES]
    assert all(column.nullable for column in columns)


def test_columns_of_a_query_with_expressions(opened):
    query = "SELECT 1 AS a, 'x%y' AS a, CAST(NULL AS numeric(9,3)) AS \"B c\", 1.5 AS d, now() AS e -- note"
    columns = opened.side(query=query).columns()
    assert natives(columns) == [
        ("a", "integer"),
        ("a", "text"),
        ("B c", "numeric(9,3)"),
        ("d", "numeric"),
        ("e", "timestamp with time zone"),
    ]


def test_columns_of_a_query_do_not_run_it(schema, opened):
    side = opened.side(query=f"SELECT 1 / (id - id) AS boom, pg_sleep(30) AS slept FROM {schema.name}.plain")
    assert [column.name for column in side.columns()] == ["boom", "slept"]


@pytest.mark.parametrize("table", ["a_view", "a_copy"])
def test_columns_of_views(schema, opened, table):
    columns = opened.side(table=(schema.name, table)).columns()
    assert natives(columns) == [
        ("whole", "integer"),
        ("exact", "numeric(18,4)"),
        ("price", "numeric(12,2)"),
        ("state", "enum"),
    ]


def test_columns_of_a_partitioned_table(schema, opened):
    columns = opened.side(table=(schema.name, "parted")).columns()
    assert natives(columns) == [("region", "integer"), ("id", "bigint"), ("note", "text")]


def test_names_with_capitals_spaces_and_quotes(schema, opened):
    side = opened.side(table=(schema.odd, 'Or"der s'))
    assert [column.name for column in side.columns()] == ["Id", 'a "b"', "Größe"]
    client = opened.client()
    assert list(PostgresSide.tables(client, f'"{schema.odd}"')) == ['Or"der s']
    assert PostgresSide.primary_keys(client, f'"{schema.odd}"') == {'Or"der s': ["Id"]}
    with pytest.raises(ConnectionFailed, match="table wasn't found"):
        opened.side(table=(schema.odd, 'or"der s')).columns()


def test_a_name_without_a_schema_is_found_in_the_search_path(postgres, opened):
    name = f"pgc_{uuid4().hex[:10]}"
    postgres.execute(f"CREATE TABLE public.{name} (id int)")
    try:
        assert natives(opened.side(table=(name,)).columns()) == [("id", "integer")]
    finally:
        postgres.execute(f"DROP TABLE public.{name}")


def test_tables_and_primary_keys_of_a_schema(schema, opened):
    client = opened.client()
    tables = PostgresSide.tables(client, schema.name)
    assert list(tables) == ["lines", "parted", "plain", "types"]
    assert natives(tables["types"]) == [(name, expected) for name, _, expected in TYPES]
    assert PostgresSide.primary_keys(client, schema.name) == {"lines": ["c", "a"], "parted": ["id", "region"]}


def test_a_select_only_user_can_read(postgres, schema):
    written = os.environ.get(f"DQPARITY_TEST_{postgres.name.upper()}_READER")
    if not written:
        pytest.skip("set DQPARITY_TEST_POSTGRES_READER")
    client = PostgresClient(login(json.loads(written)))
    try:
        assert client.rows(f"SELECT COUNT(*) AS n FROM {schema.name}.plain") == [(2,)]
        assert PostgresSide.primary_keys(client, schema.name)["lines"] == ["c", "a"]
    finally:
        client.close()


def test_one_side_reads_one_snapshot(postgres, schema, opened):
    s = schema.name
    postgres.execute(f"CREATE TABLE {s}.moving (id int)")
    count = f"SELECT COUNT(*) AS n FROM {s}.moving"
    try:
        side = opened.side(table=(s, "moving"))
        assert side.rows(count) == [(0,)]
        postgres.execute(f"INSERT INTO {s}.moving VALUES (1)")
        with pytest.raises(ConnectionFailed):
            side.rows("SELECT 1 / 0 AS n")
        assert side.rows(count) == [(0,)]
        assert opened.side(table=(s, "moving")).rows(count) == [(1,)]
        assert side.rows(
            "SELECT current_setting('transaction_isolation') AS i, current_setting('lock_timeout') AS l"
        ) == [("repeatable read", "30s")]
    finally:
        for client in opened.clients:
            client.close()
        postgres.execute(f"DROP TABLE {s}.moving")


def test_a_failed_first_query_does_not_end_the_transaction(schema, opened):
    client = opened.client()
    with pytest.raises(ConnectionFailed, match="column wasn't found"):
        client.rows(f"SELECT nope FROM {schema.name}.plain")
    assert client.rows("SELECT current_setting('transaction_read_only') AS r") == [("on",)]


@pytest.mark.parametrize(
    "statement",
    [
        "INSERT INTO {s}.plain VALUES (3)",
        "DELETE FROM {s}.plain",
        "CREATE TABLE {s}.no (id int)",
        "SELECT 1; DELETE FROM {s}.plain",
        "SELECT 1; COMMIT",
        "COMMIT; DELETE FROM {s}.plain",
    ],
)
def test_nothing_can_be_written(postgres, schema, opened, statement):
    client = opened.client()
    with pytest.raises(ConnectionFailed, match=r"read-only transaction|multiple commands"):
        client.rows(statement.format(s=schema.name))
    assert client.rows("SELECT current_setting('transaction_read_only') AS r") == [("on",)]
    assert postgres.rows(f"SELECT COUNT(*) FROM {schema.name}.plain") == [(2,)]


def test_many_rows_and_odd_text(opened):
    client = opened.client()
    rows = client.rows("SELECT g AS g, 'a%b\\c;' AS t, decode('00ff', 'hex') AS b FROM generate_series(1, 25000) AS g")
    assert len(rows) == 25000 and rows[-1] == (25000, "a%b\\c;", b"\x00\xff")
    assert client.rows("SELECT 1 AS n WHERE FALSE") == []


def test_several_threads_at_once(schema, opened):
    client = opened.client()

    def ask(number):
        if number % 5 == 0:
            with pytest.raises(ConnectionFailed, match="table wasn't found"):
                client.rows("SELECT * FROM lp_no_such_table")
            return number
        return client.rows(f"SELECT {number} AS n FROM generate_series(1, 100)")[-1][0]

    with ThreadPoolExecutor(8) as pool:
        assert list(pool.map(ask, range(80))) == list(range(80))


def test_a_wrong_password_is_tried_once(postgres, monkeypatch):
    import psycopg

    attempts = []
    connect = psycopg.connect
    monkeypatch.setattr(psycopg, "connect", lambda **settings: attempts.append(1) or connect(**settings))
    wrong = f"wrong-{uuid4().hex}"
    with pytest.raises(LoginFailed, match="Login failed") as caught:
        PostgresClient(login(postgres.settings, password=wrong))
    assert attempts == [1]
    assert wrong not in "".join(traceback.format_exception(caught.value))


def test_an_unknown_database(opened):
    with pytest.raises(ConnectionFailed, match="database wasn't found"):
        opened.client(database="lp_no_such_database")


def test_a_port_that_nothing_listens_on(postgres):
    with socket.socket() as taken:
        taken.bind((postgres.settings["host"], 0))
        port = taken.getsockname()[1]
    waits = []
    with pytest.raises(Unreachable, match="Couldn't reach the server"):
        PostgresClient(login(postgres.settings, port=port), retry_waits=(0.1, 0.1), sleep=waits.append)
    assert waits == [0.1, 0.1]


def test_a_server_name_that_does_not_exist(opened):
    with pytest.raises(ConfigError, match="No server named"):
        opened.client(server="lp-no-such-server.invalid")


def test_a_server_without_tls_is_not_used_unencrypted(postgres, opened):
    if postgres.rows("SHOW ssl") != [("off",)]:
        pytest.skip("the server offers TLS")
    for trust in (False, True):
        with pytest.raises(Unreachable, match="doesn't offer TLS"):
            opened.client(encrypt=True, trust_server_certificate=trust)


@pytest.mark.parametrize(
    ("table", "message"),
    [
        ("{s}.lp_nothing", "table wasn't found"),
        ("lp_no_schema.t", "table wasn't found"),
        ("{s}.plain", "isn't allowed to read it"),
    ],
)
def test_a_table_that_is_missing_or_not_allowed(schema, opened, table, message):
    client = opened.client(user=schema.role, password=schema.role_password)
    with pytest.raises(ConnectionFailed, match=message):
        client.rows(f"SELECT COUNT(*) AS n FROM {table.format(s=schema.name)}")


def test_a_schema_that_may_not_be_used(schema, opened):
    client = opened.client(user=schema.role, password=schema.role_password)
    side = PostgresSide(client, Relation(table=(schema.odd, 'Or"der s')), "test: side")
    with pytest.raises(ConnectionFailed, match="isn't allowed to read it"):
        side.columns()


def test_a_value_is_not_shown(opened):
    name, number = uuid4().hex, "4111"
    with pytest.raises(ConnectionFailed, match=r"invalid input syntax.*\(22P02\)") as caught:
        opened.client().rows(f"SELECT CAST('{name} {number}' || '' AS int) AS n")
    shown = "".join(traceback.format_exception(caught.value))
    assert name not in shown and number not in str(caught.value)


def test_time_outs(postgres, schema, opened):
    client = opened.client()
    client._connection.execute("SET statement_timeout = 100")
    with pytest.raises(ConnectionFailed, match="ran too long"):
        client.rows("SELECT pg_sleep(5) AS s")
    client._connection.execute("SET statement_timeout = 0")
    client._connection.execute("SET lock_timeout = 100")
    with postgres._connection.transaction():
        postgres.execute(f"LOCK TABLE {schema.name}.plain IN ACCESS EXCLUSIVE MODE")
        with pytest.raises(ConnectionFailed, match="waiting for a lock"):
            client.rows(f"SELECT COUNT(*) AS n FROM {schema.name}.plain")
    assert client.rows(f"SELECT COUNT(*) AS n FROM {schema.name}.plain") == [(2,)]


def test_a_dropped_connection(postgres, opened):
    client = opened.client()
    ((backend,),) = client.rows("SELECT pg_backend_pid() AS p")
    postgres.rows(f"SELECT pg_terminate_backend({backend})")
    for _ in range(2):
        with pytest.raises(ConnectionFailed, match="connection to the server was lost"):
            client.rows("SELECT 1 AS n")


def test_a_database_that_is_not_utf8(postgres, opened):
    name = f"pgc_latin_{uuid4().hex[:10]}"
    postgres.execute(f"CREATE DATABASE {name} ENCODING 'LATIN1' LC_COLLATE 'C' LC_CTYPE 'C' TEMPLATE template0")
    try:
        client = opened.client(database=name)
        side = PostgresSide(client, Relation(table=("pg_catalog", "pg_class")), "test: side")
        with pytest.raises(ConfigError, match="UTF8 encoding, and this one uses LATIN1"):
            side.columns()
        side = PostgresSide(client, Relation(query="SELECT 1 AS a"), "test: side")
        with pytest.raises(ConfigError, match="UTF8"):
            side.columns()
        # What the package's own queries would run into.
        with pytest.raises(ConnectionFailed, match="UTF8"):
            client.rows("SELECT coalesce(NULL, E'\\uFFFE') AS t")
        with pytest.raises(ConnectionFailed, match="UTF8"):
            client.rows("SELECT chr(65534) AS t")
        client.close()
    finally:
        postgres.execute(f"DROP DATABASE {name}")


def test_clock(opened):
    now = opened.side(table=("pg_catalog", "pg_class")).now()
    assert now.utcoffset() is not None
    assert abs(now - datetime.now(UTC)) < timedelta(minutes=5)
    client = opened.client()
    client._connection.execute("SET TimeZone = 'Asia/Kolkata'")
    client._connection.execute("SET DateStyle = 'German'")
    now = PostgresSide(client, Relation(table=("t",)), "test: side").now()
    assert now.utcoffset() == timedelta(hours=5, minutes=30)
    assert abs(now - datetime.now(UTC)) < timedelta(minutes=5)


@pytest.fixture
def tls():
    written = os.environ.get("DQPARITY_TEST_POSTGRES_TLS")
    if not written:
        pytest.skip("set DQPARITY_TEST_POSTGRES_TLS")
    return json.loads(written)


def encrypted(spec) -> bool:
    client = PostgresClient(spec, retry_waits=())
    try:
        return client.rows("SELECT ssl FROM pg_stat_ssl WHERE pid = pg_backend_pid()") == [(True,)]
    finally:
        client.close()


def test_tls_with_the_authoritys_certificate(tls):
    assert encrypted(login(tls, encrypt=True, ca_file=tls["ca_file"]))


def test_tls_without_checking_the_certificate(tls):
    assert encrypted(login(tls, encrypt=True, trust_server_certificate=True))


@pytest.mark.parametrize("trust", [False, True], ids=["checked", "name not checked"])
def test_tls_with_another_authority_is_refused(tls, trust):
    changes = {"encrypt": True, "trust_server_certificate": trust, "ca_file": tls["other_ca_file"]}
    with pytest.raises(Unreachable, match=r"certificate isn.t trusted"):
        PostgresClient(login(tls, **changes), retry_waits=())


def test_tls_with_an_unknown_authority_is_refused(tls):
    with pytest.raises(Unreachable, match=r"certificate isn.t trusted"):
        PostgresClient(login(tls, encrypt=True), retry_waits=())


def test_tls_with_a_name_the_certificate_does_not_have(tls):
    changes = {"encrypt": True, "ca_file": tls["ca_file"], "server": tls["other_host"]}
    with pytest.raises(Unreachable, match="add trust_server_certificate: true"):
        PostgresClient(login(tls, **changes), retry_waits=())
    # The way out that the message names.
    assert encrypted(login(tls, trust_server_certificate=True, **changes))


def test_tls_is_not_changed_by_a_default_list_of_authorities(tls, tmp_path, monkeypatch):
    psycopg = pytest.importorskip("psycopg")
    (tmp_path / ".postgresql").mkdir()
    with open(tls["other_ca_file"], "rb") as other:
        (tmp_path / ".postgresql" / "root.crt").write_bytes(other.read())
    monkeypatch.setenv("HOME", str(tmp_path))
    spec = login(tls, encrypt=True, trust_server_certificate=True)
    # Without a list of its own libpq would use that file, and check the certificate against it.
    with pytest.raises(psycopg.OperationalError, match="certificate verify failed"):
        psycopg.connect(
            host=spec.server,
            port=spec.port,
            dbname=spec.database,
            user=tls["user"],
            password=tls["password"],
            sslmode="require",
            connect_timeout=10,
        )
    assert encrypted(spec)


def test_a_server_that_wants_tls(tls):
    with pytest.raises(Unreachable, match="host rules"):
        PostgresClient(login(tls), retry_waits=())
