"""The MySQL and MariaDB connection against real servers. Set the variables that tests/live/conftest.py names."""

import json
import os
import re
import select
import socket
import ssl
import threading
import traceback
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest

from dqparity.connections import mysql as module
from dqparity.connections.mysql import MySqlClient, MySqlSide
from dqparity.errors import ConnectionFailed, LoginFailed, Unreachable
from dqparity.model import ConnectionSpec, Family, Relation

pytestmark = pytest.mark.live

RUN = uuid4().hex[:8]
DATABASE = f"lp_client_{RUN}"  # its own for each run, so that two runs can't drop each other's tables
ODD = "Odd Name \"x\" `y` 'z' 100%"
ODD_COLUMN = 'Id `1` "a"'
PASSWORD = f"Lp-{uuid4().hex[:16]}-ü;'}}@"

TYPES = {
    "id": "int NOT NULL",
    "tiny": "tinyint",
    "tiny_u": "tinyint unsigned",
    "flag": "tinyint(1)",
    "small": "smallint",
    "medium": "mediumint unsigned",
    "whole_u": "int unsigned",
    "big": "bigint",
    "big_u": "bigint unsigned NOT NULL",
    "amount": "decimal(10,2)",
    "wide_u": "decimal(38,10) unsigned",
    "counted": "decimal(5,0)",
    "padded": "int(5) unsigned zerofill",
    "ratio": "float",
    "exact_ratio": "double",
    "ratio_u": "float unsigned",
    "exact_ratio_u": "double unsigned",
    "ratio_md": "float(7,4)",
    "one_bit": "bit(1)",
    "bits": "bit(8)",
    "born": "date",
    "made": "datetime",
    "made_6": "datetime(6)",
    "seen": "timestamp(3) NULL",
    "at": "time",
    "at_6": "time(6)",
    "yr": "year",
    "code": "char(3)",
    "name": "varchar(20)",
    "name_bin": "varchar(20) COLLATE utf8mb4_bin",
    "latin": "varchar(10) CHARACTER SET latin1",
    "fixed_bytes": "binary(4)",
    "some_bytes": "varbinary(16)",
    "tiny_text": "tinytext",
    "note": "text",
    "latin_note": "text CHARACTER SET latin1",
    "medium_note": "mediumtext",
    "long_note": "longtext",
    "tiny_blob": "tinyblob",
    "a_blob": "blob",
    "medium_blob": "mediumblob",
    "long_blob": "longblob",
    "kind": "enum('a','bbb')",
    "tags": "set('x','yy')",
    "doc": "json",
    "shape": "geometry",
    "spot": "point",
}


def spec(of, user=None, password=None, **changes):
    values = of if isinstance(of, dict) else of.settings
    variable = f"LP_PASSWORD_{uuid4().hex}"
    os.environ[variable] = values["password"] if password is None else password
    given = {
        "name": "test",
        "server": values["host"],
        "port": values["port"],
        "database": values["database"],
        "auth": {"user": user or values["user"], "password": {"env": variable}},
        "type": "mysql",
        "trust_server_certificate": True,
    }
    return ConnectionSpec(**(given | changes))


def reader(server, **changes):
    written = os.environ.get(f"DQPARITY_TEST_{server.name.upper()}_READER")
    if not written:
        pytest.skip(f"set DQPARITY_TEST_{server.name.upper()}_READER to run this")
    return spec(json.loads(written), **changes)


@contextmanager
def opened(connection):
    client = MySqlClient(connection)
    try:
        yield client
    finally:
        client.close()


def side(client, *table, query=None):
    return MySqlSide(client, Relation(table=table or None, query=query), "test: side")


def quoted(name):
    return "`" + name.replace("`", "``") + "`"


@pytest.fixture(scope="module")
def server(mysql):
    mysql.execute(f"CREATE DATABASE {DATABASE} CHARACTER SET utf8mb4")
    shared = f"lp_client_{RUN}"
    try:
        columns = ", ".join(f"{quoted(name)} {kind}" for name, kind in TYPES.items())
        mysql.execute(f"CREATE TABLE {DATABASE}.types ({columns})")
        mysql.execute(f"CREATE VIEW {DATABASE}.a_view AS SELECT id, amount, name FROM {DATABASE}.types")
        mysql.execute(f"CREATE TABLE {DATABASE}.{quoted(ODD)} ({quoted(ODD_COLUMN)} int, `With Space` text)")
        mysql.execute(f"CREATE TABLE {DATABASE}.orders (lower_column int PRIMARY KEY)")
        mysql.execute(f"CREATE TABLE {DATABASE}.Orders (Upper_Column int)")
        mysql.execute(f"CREATE TABLE {DATABASE}.keyed (a int, b varchar(10), c int, PRIMARY KEY (b, a), UNIQUE (c))")
        mysql.execute(f"CREATE TABLE {DATABASE}.counted (n int) ENGINE=InnoDB")
        mysql.execute(f"INSERT INTO {DATABASE}.counted VALUES (1), (2)")
        mysql.execute(f"CREATE TABLE {shared} (n int, amount decimal(10,2))")
        mysql.execute(f"INSERT INTO {shared} VALUES (1, 2.50)")
        mysql.shared = shared
        yield mysql
    finally:
        mysql.execute(f"DROP DATABASE IF EXISTS {DATABASE}")
        mysql.execute(f"DROP TABLE IF EXISTS {shared}")


@pytest.fixture
def client(server):
    with opened(spec(server, database=DATABASE)) as client:
        yield client


def natives(columns):
    return {column.name: column.type.native for column in columns}


def test_columns_of_a_table(server, client):
    columns = side(client, "types").columns()
    assert [column.name for column in columns] == list(TYPES)
    found = {column.name: column for column in columns}
    assert found["amount"].type.native == "decimal(10,2)"
    assert found["kind"].type.native == "enum('a','bbb')"
    assert found["big_u"].type.whole_max == 2**64 - 1
    assert found["big_u"].nullable is False and found["name"].nullable is True
    assert found["flag"].type.family is Family.NUMBER and found["one_bit"].type.family is Family.BOOLEAN
    assert side(client, DATABASE, "types").columns() == columns
    assert list(natives(side(client, "a_view").columns())) == ["id", "amount", "name"]


def test_names_with_odd_characters_and_capitals(server, client):
    assert list(natives(side(client, ODD).columns())) == [ODD_COLUMN, "With Space"]
    assert list(natives(side(client, DATABASE, "Orders").columns())) == ["Upper_Column"]
    assert list(natives(side(client, "orders").columns())) == ["lower_column"]


def test_columns_of_a_query_match_the_tables(server, client):
    table = {column.name: column for column in side(client, "types").columns()}
    query = {column.name: column for column in side(client, query="SELECT * FROM types").columns()}
    assert list(query) == list(table)
    different = {}
    for name, column in query.items():
        ours, theirs = column.type, table[name].type
        same = (ours.family, ours.length, ours.scale, ours.whole_max, ours.fixed, ours.instant, ours.six_digits)
        if same != (
            theirs.family,
            theirs.length,
            theirs.scale,
            theirs.whole_max,
            theirs.fixed,
            theirs.instant,
            theirs.six_digits,
        ):
            different[name] = (theirs.native, ours.native)
        assert column.nullable == table[name].nullable, name
    print(server.name, "differs:", different)
    print(server.name, "names:", {n: c.type.native for n, c in query.items() if c.type.native != table[n].type.native})
    # The names differ where the protocol can't tell (display widths, enum, set, the kind of shape); nothing else does.
    assert different == {}
    # The dialect knows a float by its name.
    for name in ("ratio", "exact_ratio", "ratio_u", "exact_ratio_u"):
        assert query[name].type.native == table[name].type.native
        assert table[name].type.family is Family.FLOAT
    assert query["ratio_md"].type.six_digits and table["ratio_md"].type.six_digits


def test_columns_of_a_query_with_expressions(server, client):
    columns = side(
        client,
        query="SELECT 1 AS one, COUNT(*) AS n, SUM(amount) AS total, CONCAT(name, 'x') AS joined, "
        "CAST(amount AS CHAR) AS shown, NOW(6) AS moment, NULL AS nothing FROM types GROUP BY name, amount",
    ).columns()
    print(server.name, "expressions:", natives(columns))
    types = {column.name: column.type for column in columns}
    assert types["n"].family is Family.NUMBER and types["total"].scale == 2
    assert types["joined"].family is Family.TEXT and types["moment"].scale == 6


def test_tables_and_primary_keys_of_a_database(server, client):
    tables = MySqlSide.tables(client, DATABASE)
    assert sorted(tables) == sorted(["types", ODD, "orders", "Orders", "keyed", "counted"])  # no view
    assert tables["types"] == side(client, "types").columns()
    assert [column.name for column in tables["Orders"]] == ["Upper_Column"]
    assert MySqlSide.primary_keys(client, f"`{DATABASE}`") == {"keyed": ["b", "a"], "orders": ["lower_column"]}


def test_listing_tables_reads_one_database_only(server, client, monkeypatch):
    """Before MySQL 8, and in MariaDB, a join on the schema reads every database, which can take many minutes."""
    asked = []
    rows = client.rows
    monkeypatch.setattr(client, "rows", lambda sql: asked.append(sql) or rows(sql))
    MySqlSide.tables(client, DATABASE)
    MySqlSide.primary_keys(client, DATABASE)
    side(client, "types").columns()
    plans = [str(rows(f"EXPLAIN {sql}")) for sql in asked if "information_schema" in sql]
    print(server.name, [plan.count("Scanned") for plan in plans])
    assert len(plans) == 3 and not [plan for plan in plans if "all databases" in plan]


def test_clock(server, client):
    now = side(client, "types").now()
    assert abs(now - datetime.now(UTC)) < timedelta(minutes=2)


def test_one_snapshot_until_closed(server):
    with opened(spec(server, database=DATABASE)) as client:
        assert client.rows("SELECT COUNT(*) FROM counted") == [(2,)]
        server.execute(f"INSERT INTO {DATABASE}.counted VALUES (3)")
        with pytest.raises(ConnectionFailed):
            client.rows("SELECT no_such_column FROM counted")
        assert client.rows("SELECT COUNT(*) FROM counted") == [(2,)]
    with opened(spec(server, database=DATABASE)) as later:
        assert later.rows("SELECT COUNT(*) FROM counted") == [(3,)]
    server.execute(f"DELETE FROM {DATABASE}.counted WHERE n = 3")


def test_the_snapshot_is_taken_on_connecting(server):
    with opened(spec(server, database=DATABASE)) as client:
        server.execute(f"INSERT INTO {DATABASE}.counted VALUES (4)")
        assert client.rows("SELECT COUNT(*) FROM counted") == [(2,)]
    server.execute(f"DELETE FROM {DATABASE}.counted WHERE n = 4")


@pytest.mark.parametrize(
    "statement",
    [
        "INSERT INTO counted VALUES (9)",
        "DELETE FROM counted",
        "CREATE TABLE made_by_reader (n int)",
        "DROP TABLE keyed",
        "SELECT n FROM counted FOR UPDATE; DELETE FROM counted",
    ],
)
def test_a_write_is_refused(server, client, statement):
    with pytest.raises(ConnectionFailed) as error:
        client.rows(statement)
    print(server.name, error.value)
    assert server.rows(f"SELECT COUNT(*) FROM {DATABASE}.counted") == [(2,)]
    assert len(MySqlSide.tables(client, DATABASE)) == 6


def test_threads_share_a_client(server, client):
    def work(number):
        return [client.rows(f"SELECT {number}, {step}")[0] for step in range(20)]

    with ThreadPoolExecutor(8) as pool:
        for number, rows in enumerate(pool.map(work, range(8))):
            assert rows == [(number, step) for step in range(20)]


def test_percent_and_bytes_values(server, client):
    assert client.rows("SELECT '100%s' AS t, CAST('a' AS BINARY) AS b") == [("100%s", b"a")]


def test_a_query_may_take_longer_than_signing_in(server, monkeypatch):
    monkeypatch.setattr(module, "LOGIN_TIMEOUT", 2)
    with opened(spec(server)) as client:
        assert client.rows("SELECT SLEEP(3)") == [(0,)]


def test_missing_table_and_no_permission(server):
    with opened(reader(server)) as client:
        assert [c.type.native for c in side(client, server.shared).columns()][1] == "decimal(10,2)"
        assert client.rows(f"SELECT COUNT(*) FROM {server.shared}") == [(1,)]
        with pytest.raises(ConnectionFailed, match=r"wasn't found.*doesn't exist.*\((1146|1142)\)"):
            client.rows("SELECT * FROM no_such_table")
        with pytest.raises(ConnectionFailed, match="wasn't found"):
            side(client, "no_such_table").columns()
        with pytest.raises(ConnectionFailed, match=r"may not read.*\(1142\)") as error:
            client.rows(f"SELECT * FROM {DATABASE}.counted")
        print(server.name, error.value)
        with pytest.raises(ConnectionFailed, match="wasn't found"):
            side(client, DATABASE, "counted").columns()
        assert MySqlSide.tables(client, DATABASE) == {}
    with pytest.raises(ConnectionFailed, match=r"no right to the database.*\(1044\)"):
        MySqlClient(reader(server, database=DATABASE))


def test_unknown_database(server):
    with pytest.raises(ConnectionFailed, match=r"no database with this name.*\(1049\)"):
        MySqlClient(spec(server, database=f"nothing_{RUN}"))


@contextmanager
def account(server, options):
    name = f"lp_c_{uuid4().hex[:10]}"
    escaped = PASSWORD.replace("\\", "\\\\").replace("'", "''")
    server.execute(f"CREATE USER '{name}'@'%' IDENTIFIED BY '{escaped}' {options}")
    try:
        server.execute(f"GRANT SELECT ON {DATABASE}.* TO '{name}'@'%'")
        yield name
    finally:
        server.execute(f"DROP USER '{name}'@'%'")


def test_a_password_with_odd_characters(server):
    with account(server, "") as user, opened(spec(server, user, PASSWORD, database=DATABASE)) as client:
        assert client.rows("SELECT 1") == [(1,)]


def test_a_wrong_password_is_tried_once(server):
    waits = []
    wrong = f"wrong-{uuid4().hex}"
    with account(server, "") as user, pytest.raises(LoginFailed) as error:
        MySqlClient(spec(server, user, wrong, database=DATABASE), sleep=waits.append)
    assert re.search(r"Check the user name and the password.*\((1045|1698)\)", str(error.value))
    text = "".join(traceback.format_exception(error.value))
    assert wrong not in text and "pymysql" not in text and waits == []


@pytest.mark.parametrize("options, expected", [("ACCOUNT LOCK", "locked"), ("PASSWORD EXPIRE", "password has expired")])
def test_an_account_that_cannot_sign_in(server, options, expected):
    with account(server, "") as user:
        server.execute(f"ALTER USER '{user}'@'%' {options}")
        with pytest.raises(LoginFailed, match=expected) as error:
            MySqlClient(spec(server, user, PASSWORD, database=DATABASE))
    print(server.name, error.value)


def test_too_many_connections_is_waited_for(server):
    waits = []
    with account(server, "WITH MAX_USER_CONNECTIONS 1") as user:
        connection = spec(server, user, PASSWORD, database=DATABASE)
        with opened(connection):
            with pytest.raises(ConnectionFailed, match=r"no free connection.*\((1203|1226)\)") as error:
                MySqlClient(connection, retry_waits=(0.1, 0.1), sleep=waits.append)
            print(server.name, error.value, waits)


def test_a_table_that_changed_after_the_snapshot(server, client):
    server.execute(f"CREATE TABLE {DATABASE}.changing (n int)")
    try:
        with opened(spec(server, database=DATABASE)) as early:
            server.execute(f"ALTER TABLE {DATABASE}.changing ADD COLUMN m int, ALGORITHM=COPY")
            with pytest.raises(ConnectionFailed, match=r"definition changed.*\(1412\)"):
                early.rows("SELECT * FROM changing")
    finally:
        server.execute(f"DROP TABLE {DATABASE}.changing")


def test_lock_and_statement_time_outs(server, client):
    client.rows("SET SESSION lock_wait_timeout = 1")
    server.execute(f"LOCK TABLES {DATABASE}.keyed WRITE")
    try:
        with pytest.raises(ConnectionFailed, match=r"waiting for a lock.*\(1205\)"):
            client.rows("SELECT * FROM keyed")
    finally:
        server.execute("UNLOCK TABLES")
    limit = "max_statement_time = 0.2" if server.name == "mariadb" else "max_execution_time = 200"
    client.rows(f"SET SESSION {limit}")
    catalog = "information_schema.columns"
    with pytest.raises(ConnectionFailed, match=r"took longer than the server allows.*\((3024|1969)\)"):
        client.rows(f"SELECT COUNT(*) FROM {catalog} a, {catalog} b, {catalog} c")


def test_a_row_longer_than_the_server_allows(server, client):
    from dqparity.dialects.mysql import _overflow

    half = int(server.rows("SELECT @@max_allowed_packet")[0][0] * 0.6)
    row = f"CONCAT(REPEAT('a', {half}), REPEAT('b', {half}))"
    with pytest.raises(ConnectionFailed, match="Raise that server setting"):
        client.rows(f"SELECT IFNULL({row}, {_overflow('n')}) FROM counted")


def test_no_server_on_the_port(server):
    with socket.socket() as free:
        free.bind(("127.0.0.1", 0))
        port = free.getsockname()[1]
    waits = []
    with pytest.raises(Unreachable, match=r"Couldn't reach the server.*\(2003\)"):
        MySqlClient(spec(server, server="127.0.0.1", port=port), retry_waits=(0.1,), sleep=waits.append)
    assert waits == [0.1]


def cipher(client):
    return client.rows("SHOW SESSION STATUS LIKE 'Ssl_cipher'")[0][1]


def test_a_certificate_that_is_not_trusted_is_refused(server):
    waits = []
    with pytest.raises(
        Unreachable, match=r"ca_file.*trust_server_certificate.*encrypt.*certificate verify failed"
    ) as e:
        MySqlClient(spec(server, trust_server_certificate=False), sleep=waits.append)
    print(server.name, e.value)
    assert waits == []


def test_trusting_the_certificate_and_no_encryption(server):
    with opened(spec(server)) as client:
        assert cipher(client)
    with opened(spec(server, encrypt=False, trust_server_certificate=False)) as client:
        assert cipher(client) == ""


def test_ca_file_of_the_servers_own_certificate(server, tmp_path):
    directory, authority = server.rows("SELECT @@datadir, @@ssl_ca")[0]
    path = os.path.join(directory, authority or "")
    if not authority or not os.access(path, os.R_OK):
        pytest.skip("this server's certificate authority isn't in a file")
    # MySQL's own certificate names no host, so only the authority can be checked.
    with pytest.raises(Unreachable, match=r"keep ca_file and add trust_server_certificate: true.*mismatch"):
        MySqlClient(spec(server, trust_server_certificate=False, ca_file=path))
    with opened(spec(server, ca_file=path)) as client:
        assert cipher(client)
    other, _, _ = certificates(tmp_path)
    with pytest.raises(Unreachable, match="certificate verify failed"):
        MySqlClient(spec(server, ca_file=str(other)))


def certificates(folder):
    """A certificate authority and a server certificate for localhost that it signed, as files."""
    pytest.importorskip("cryptography")
    from cryptography import x509
    from cryptography.hazmat.primitives import hashes, serialization
    from cryptography.hazmat.primitives.asymmetric import rsa

    def made(subject, key, issuer, signer, extension):
        now = datetime.now(UTC)
        builder = x509.CertificateBuilder().subject_name(subject).issuer_name(issuer).public_key(key.public_key())
        builder = builder.serial_number(x509.random_serial_number()).not_valid_before(now - timedelta(days=1))
        builder = builder.not_valid_after(now + timedelta(days=1)).add_extension(extension, critical=True)
        return builder.sign(signer, hashes.SHA256())

    def named(text):
        return x509.Name([x509.NameAttribute(x509.NameOID.COMMON_NAME, text)])

    keys = [rsa.generate_private_key(public_exponent=65537, key_size=2048) for _ in range(2)]
    authority = made(
        named("test authority"),
        keys[0],
        named("test authority"),
        keys[0],
        x509.BasicConstraints(ca=True, path_length=None),
    )
    names = x509.SubjectAlternativeName([x509.DNSName("localhost")])
    leaf = made(named("localhost"), keys[1], authority.subject, keys[0], names)
    ca, cert, key = (folder / name for name in ("ca.pem", "cert.pem", "key.pem"))
    ca.write_bytes(authority.public_bytes(serialization.Encoding.PEM))
    cert.write_bytes(leaf.public_bytes(serialization.Encoding.PEM))
    key.write_bytes(
        keys[1].private_bytes(
            serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption()
        )
    )
    return ca, cert, key


def packet(connection):
    data = b""
    while len(data) < 4 or len(data) < 4 + int.from_bytes(data[:3], "little"):
        part = connection.recv(4 if len(data) < 4 else 4 + int.from_bytes(data[:3], "little") - len(data))
        if not part:
            raise OSError("closed")
        data += part
    return data


def relay(listener, upstream, context):
    """Passes one MySQL connection on, showing the client a certificate of our own."""
    try:
        client, _ = listener.accept()
        server = socket.create_connection(upstream, 10)
        client.sendall(packet(server))  # the server's greeting
        server.sendall(packet(client))  # the client's request for TLS
        unchecked = ssl.create_default_context()
        unchecked.check_hostname = False
        unchecked.verify_mode = ssl.CERT_NONE
        server = unchecked.wrap_socket(server)
        client = context.wrap_socket(client, server_side=True)
        other = {client: server, server: client}
        while True:
            ready = [s for s in other if s.pending()] or select.select(list(other), [], [], 10)[0]
            if not ready:
                return
            for source in ready:
                source.settimeout(0)
                try:
                    data = source.recv(65536)
                except ssl.SSLWantReadError:
                    continue  # a message of TLS itself, such as a session ticket: waiting here would block both ways
                finally:
                    source.settimeout(10)
                if not data:
                    return
                other[source].sendall(data)
    except OSError:
        pass  # the client refused the certificate or closed


@contextmanager
def relayed(server, cert, key):
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(cert, key)
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        listener.listen()
        listener.settimeout(10)
        upstream = (server.settings["host"], server.settings["port"])
        thread = threading.Thread(target=relay, args=(listener, upstream, context), daemon=True)
        thread.start()
        yield listener.getsockname()[1]
        thread.join(15)


def test_ca_file_with_a_certificate_that_names_the_server(server, tmp_path):
    ca, cert, key = certificates(tmp_path)
    checked = {"trust_server_certificate": False, "ca_file": str(ca)}
    with relayed(server, cert, key) as port, opened(spec(server, server="localhost", port=port, **checked)) as client:
        assert cipher(client) and client.rows("SELECT 1") == [(1,)]
    with relayed(server, cert, key) as port, pytest.raises(Unreachable, match=r"(?i)ip address mismatch"):
        MySqlClient(spec(server, server="127.0.0.1", port=port, **checked))
    any_name = {"trust_server_certificate": True, "ca_file": str(ca)}
    with relayed(server, cert, key) as port, opened(spec(server, server="127.0.0.1", port=port, **any_name)) as client:
        assert cipher(client)
    (tmp_path / "other").mkdir()
    other = {"trust_server_certificate": True, "ca_file": str(certificates(tmp_path / "other")[0])}
    with relayed(server, cert, key) as port, pytest.raises(Unreachable, match="certificate verify failed"):
        MySqlClient(spec(server, server="localhost", port=port, **other))
    with relayed(server, cert, key) as port, pytest.raises(Unreachable, match="certificate verify failed"):
        MySqlClient(spec(server, server="localhost", port=port, trust_server_certificate=False))
