import socket
import ssl
import sys
import traceback
from types import ModuleType, SimpleNamespace
from typing import Any

import pytest

from dqparity.connections import base, mysql
from dqparity.connections.mysql import FAILURES, MySqlClient, MySqlSide
from dqparity.errors import ConfigError, ConnectionFailed, LoginFailed, Unreachable
from dqparity.model import ConnectionSpec, Family, Relation

LOGIN = {"user": "reader", "password": {"env": "LP_PASSWORD"}}
PASSWORD = "p@ss;'w{}ö€ %s"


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
def contexts(monkeypatch):
    """Records the certificate file each TLS context was made with; no file is read."""
    made = []
    create = ssl.create_default_context

    def fake(cafile=None):
        made.append(cafile)
        return create()

    monkeypatch.setattr(mysql.ssl, "create_default_context", fake)
    return made


def spec(**changes):
    settings: dict[str, Any] = {"name": "erp", "server": "host", "database": "db", "auth": LOGIN, "type": "mysql"}
    return ConnectionSpec(**(settings | changes))


class ServerError(Exception):
    """Like pymysql's errors: (number, message), and sometimes the error that caused it."""

    def __init__(self, number, message, cause=None):
        super().__init__(number, message)
        if cause:
            self.original_exception = cause


class Cursor:
    def __init__(self, connection):
        self.connection = connection
        self._result: Any = None
        self.answer: list[tuple[Any, ...]] = []

    def __enter__(self):
        return self

    def __exit__(self, *exception):
        pass

    def execute(self, sql, *args):
        assert not args  # a query with "%" must reach the server as it is
        self.connection.log.append(sql)
        for fragment, outcome in self.connection.answers.items():
            if fragment in sql:
                if isinstance(outcome, Exception):
                    raise outcome
                self.answer = outcome
                self._result = SimpleNamespace(fields=outcome)
                return

    def fetchall(self):
        return self.answer


class Connection:
    def __init__(self, answers, arguments):
        self.answers = answers
        self.log: list[str] = []
        self._read_timeout = arguments["read_timeout"]
        self.rolled_back = self.closed = False

    def cursor(self):
        return Cursor(self)

    def rollback(self):
        self.rolled_back = True

    def close(self):
        self.closed = True


class Driver(ModuleType):
    def __init__(self, answers=None, refusals=()):
        super().__init__("pymysql")
        self.answers = answers or {}
        self.refusals = list(refusals)
        self.calls: list[dict[str, Any]] = []
        self.connections: list[Connection] = []

    def connect(self, **arguments):
        self.calls.append(arguments)
        if self.refusals:
            raise self.refusals.pop(0)
        self.connections.append(Connection(self.answers, arguments))
        return self.connections[-1]


@pytest.fixture
def driver(monkeypatch):
    def install(answers=None, refusals=()):
        module = Driver(answers, refusals)
        monkeypatch.setitem(sys.modules, "pymysql", module)
        return module

    return install


def test_connects_and_prepares_one_read_only_snapshot(driver, lookups):
    module = driver()
    client = MySqlClient(spec())
    arguments = module.calls[0]
    assert (arguments["host"], arguments["port"], arguments["database"]) == ("host", 3306, "db")
    assert arguments["user"] == "reader"
    assert arguments["password"] == PASSWORD.encode("utf-8")
    assert arguments["connect_timeout"] == arguments["read_timeout"] == 30
    assert (arguments["charset"], arguments["autocommit"], arguments["program_name"]) == ("utf8mb4", True, "dqparity")
    connection = module.connections[0]
    assert connection._read_timeout == 3600  # a query may take far longer than signing in
    assert connection.log == [
        "SET SESSION TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY",
        "SET SESSION lock_wait_timeout = 30",
        "SET SESSION innodb_lock_wait_timeout = 30",
        "START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY",
    ]
    assert lookups == ["host"]
    client.close()
    assert connection.rolled_back and connection.closed


def test_port_and_no_database(driver):
    module = driver()
    MySqlClient(spec(port=3310, database=""))
    assert module.calls[0]["port"] == 3310 and module.calls[0]["database"] is None


@pytest.mark.parametrize(
    "changes, verify, check_name, cafile",
    [
        ({}, ssl.CERT_REQUIRED, True, None),
        ({"ca_file": "ca.pem"}, ssl.CERT_REQUIRED, True, "ca.pem"),
        ({"trust_server_certificate": True}, ssl.CERT_NONE, False, None),
        ({"trust_server_certificate": True, "ca_file": "ca.pem"}, ssl.CERT_REQUIRED, False, "ca.pem"),
    ],
)
def test_encryption_settings(driver, contexts, changes, verify, check_name, cafile):
    module = driver()
    MySqlClient(spec(**changes))
    context = module.calls[0]["ssl"]
    assert (context.verify_mode, context.check_hostname) == (verify, check_name)
    assert [str(path) if path else None for path in contexts] == [cafile]
    assert not context.verify_flags & ssl.VERIFY_X509_STRICT
    assert "ssl_disabled" not in module.calls[0]


def test_no_encryption(driver):
    module = driver()
    MySqlClient(spec(encrypt=False, ca_file="ca.pem"))
    assert module.calls[0]["ssl_disabled"] is True and "ssl" not in module.calls[0]


def test_a_ca_file_that_cannot_be_read(driver, monkeypatch):
    module = driver()
    monkeypatch.undo()
    monkeypatch.setitem(sys.modules, "pymysql", module)
    monkeypatch.setenv("LP_PASSWORD", PASSWORD)
    monkeypatch.setattr(base.socket, "getaddrinfo", lambda host, port: None)
    with pytest.raises(ConfigError, match=r"ca_file no-such\.pem can't be read"):
        MySqlClient(spec(ca_file="no-such.pem"))
    assert module.calls == []


@pytest.mark.parametrize("auth", ["entra", {"access_token": {"env": "LP_PASSWORD"}}])
def test_a_token_cannot_sign_in(driver, auth):
    module = driver()
    with pytest.raises(ConfigError, match="need a user name and password"):
        MySqlClient(spec(auth=auth))
    assert module.calls == []


def test_missing_package(monkeypatch):
    monkeypatch.setitem(sys.modules, "pymysql", None)
    with pytest.raises(ConfigError, match="%pip install pymysql"):
        MySqlClient(spec())


def test_a_server_that_does_not_exist_is_reported_at_once(driver, monkeypatch):
    module = driver()

    def unknown(host, port):
        raise socket.gaierror(socket.EAI_NONAME, "unknown")

    monkeypatch.setattr(base.socket, "getaddrinfo", unknown)
    with pytest.raises(ConfigError, match="No server named host"):
        MySqlClient(spec())
    assert module.calls == []


@pytest.mark.parametrize(
    "error",
    [
        ServerError(1040, "Too many connections"),
        ServerError(1203, "User x already has more than 'max_user_connections' active connections"),
        ServerError(2003, "Can't connect to MySQL server on 'host'", ConnectionRefusedError()),
        ServerError(2013, "Lost connection to MySQL server during query"),
    ],
)
def test_retries_what_may_work_later(driver, error):
    module = driver(refusals=[error, error])
    waits: list[float] = []
    MySqlClient(spec(), sleep=waits.append)
    assert len(module.calls) == 3 and waits == [2.0, 4.0]


@pytest.mark.parametrize(
    "error",
    [
        ServerError(1045, "Access denied for user 'x'@'y' (using password: YES)"),
        ServerError(1129, "Host 'x' is blocked because of many connection errors"),
        ServerError(1226, "User 'x' has exceeded the 'max_connections_per_hour' resource (current value: 1)"),
        ServerError(2003, "Can't connect to MySQL server on 'host' (timed out)", TimeoutError("timed out")),
        ServerError(2013, "Lost connection to MySQL server during query (timed out)"),
        ServerError(2003, "Can't connect to MySQL server", socket.gaierror("unknown")),
        ServerError(2003, "Can't connect to MySQL server", ssl.SSLCertVerificationError("certificate verify failed")),
    ],
)
def test_never_retries_what_cannot_help(driver, error):
    module = driver(refusals=[error])
    waits: list[float] = []
    with pytest.raises(ConnectionFailed):
        MySqlClient(spec(), sleep=waits.append)
    assert len(module.calls) == 1 and waits == []


# number, the server's words, the error to raise and a part of what the user is told
KNOWN = [
    (1045, "Access denied for user 'u'@'h' (using password: YES)", LoginFailed, "user name and the password"),
    (1698, "Access denied for user 'u'@'h'", LoginFailed, "user name and the password"),
    (3118, "Access denied for user 'u'@'h'. Account is locked.", LoginFailed, "locked"),
    (4151, "Access denied, this account is locked", LoginFailed, "locked"),
    (
        3955,
        "Access denied for user 'u'@'h'. Account is blocked for 1 day(s) (1 day(s) remaining) due to 3 consecutive "
        "failed logins.",
        LoginFailed,
        "too many wrong passwords",
    ),
    (4150, "User is blocked because of too many credential errors", LoginFailed, "too many wrong passwords"),
    (1862, "Your password has expired. To log in you must change it", LoginFailed, "expired"),
    (1820, "You must reset your password using ALTER USER statement", LoginFailed, "expired"),
    (1251, "Client does not support authentication protocol requested by server", LoginFailed, "mysql_native"),
    (2059, "Authentication plugin 'x' not configured", LoginFailed, "mysql_native"),
    (1044, "Access denied for user 'u'@'h' to database 'd'", ConnectionFailed, "no right to the database"),
    (1049, "Unknown database 'd'", ConnectionFailed, "no database with this name"),
    (1142, "SELECT command denied to user 'u'@'h' for table 't'", ConnectionFailed, "may not read"),
    (1143, "SELECT command denied to user 'u'@'h' for column 'c' in table 't'", ConnectionFailed, "may not read"),
    (1146, "Table 'd.t' doesn't exist", ConnectionFailed, "wasn't found"),
    (1060, "Duplicate column name 'a'", ConnectionFailed, "own alias"),
    (1130, "Host 'h' is not allowed to connect to this MySQL server", Unreachable, "from this address"),
    (1129, "Host 'h' is blocked because of many connection errors", Unreachable, "blocked this address"),
    (3159, "Connections using insecure transport are prohibited", Unreachable, "Leave encrypt on"),
    (2026, "SSL is required but the server doesn't support it", Unreachable, "encrypt: false"),
    (
        2003,
        "Can't connect to MySQL server on 'h' ([SSL: CERTIFICATE_VERIFY_FAILED] certificate verify failed: "
        "self-signed certificate (_ssl.c:1006))",
        Unreachable,
        "Set ca_file",
    ),
    (
        2003,
        "Can't connect to MySQL server on 'h' ([SSL: CERTIFICATE_VERIFY_FAILED] certificate verify failed: "
        "Hostname mismatch, certificate is not valid for 'h'. (_ssl.c:1006))",
        Unreachable,
        "keep ca_file and add trust_server_certificate: true",
    ),
    (2003, "Can't connect to MySQL server on 'h' (timed out)", Unreachable, "firewall"),
    (1040, "Too many connections", ConnectionFailed, "no free connection"),
    (1226, "User 'u' has exceeded the 'max_questions' resource (current value: 5)", ConnectionFailed, "limit"),
    (1205, "Lock wait timeout exceeded; try restarting transaction", ConnectionFailed, "lock"),
    (1213, "Deadlock found when trying to get lock", ConnectionFailed, "lock"),
    (3024, "Query execution was interrupted, maximum statement execution time exceeded", ConnectionFailed, "longer"),
    (1969, "Query execution was interrupted (max_statement_time exceeded)", ConnectionFailed, "longer"),
    (1317, "Query execution was interrupted", ConnectionFailed, "cancelled"),
    (1412, "Table definition has changed, please retry transaction", ConnectionFailed, "definition changed"),
    (1053, "Server shutdown in progress", ConnectionFailed, "shutting down"),
    (2006, "MySQL server has gone away (BrokenPipeError(32, 'Broken pipe'))", Unreachable, "lost"),
    (2013, "Lost connection to MySQL server during query (timed out)", Unreachable, "lost"),
    (
        1690,
        "DOUBLE value is out of range in 'exp((length('dqparity: a row or value is longer than "
        "max_allowed_packet, raise that server setting') + 1000))'",
        ConnectionFailed,
        "Raise that server setting",
    ),
]


def explained(text):
    return next(item for item in FAILURES if base.re.search(item.pattern, text, base.re.IGNORECASE))


@pytest.mark.parametrize("number, words, kind, plain", KNOWN)
def test_each_known_failure_has_a_plain_sentence(driver, number, words, kind, plain):
    driver({"SELECT x": ServerError(number, words)})
    client = MySqlClient(spec())
    with pytest.raises(kind) as error:
        client.rows("SELECT x")
    assert type(error.value) is kind
    assert str(error.value).startswith("erp: ") and plain in str(error.value)
    assert str(error.value).endswith(f"({number})")
    # Through a pipeline or another driver the number is missing, and the words have to do.
    if number not in (1317,):
        found = explained(words)
        assert plain in found.text and found.kind is kind


def test_a_closed_connection(driver):
    driver({"SELECT x": ServerError(0, "")})
    with pytest.raises(Unreachable, match=r"was lost.*the connection is closed$"):
        MySqlClient(spec()).rows("SELECT x")


def test_an_unknown_error_keeps_its_number_and_hides_values(driver):
    driver({"SELECT x": ServerError(1292, "Truncated incorrect DOUBLE value: 'Jane Smith'")})
    with pytest.raises(ConnectionFailed) as error:
        MySqlClient(spec()).rows("SELECT x")
    assert "reported an error" in str(error.value) and "(1292)" in str(error.value)
    assert "Jane" not in str(error.value)


def test_secrets_stay_out_of_messages_and_tracebacks(driver):
    driver(refusals=[ServerError(1045, f"Access denied for {PASSWORD}")])
    with pytest.raises(LoginFailed) as error:
        MySqlClient(spec())
    text = "".join(traceback.format_exception(error.value))
    assert PASSWORD not in text and "ServerError" not in text and "***" in text


@pytest.mark.parametrize("package", ["cryptography", "pynacl"])
def test_a_missing_package_for_the_sign_in(driver, package):
    needed = RuntimeError(f"'{package}' package is required for this auth method")
    driver(refusals=[needed])
    with pytest.raises(ConfigError, match=f"needs the {package} package.*%pip install {package}"):
        MySqlClient(spec())


def test_another_runtime_error(driver):
    driver(refusals=[RuntimeError("something else")])
    with pytest.raises(ConnectionFailed, match="something else"):
        MySqlClient(spec())


def test_a_session_that_cannot_be_prepared_is_closed(driver):
    module = driver({"START TRANSACTION": ServerError(1064, "You have an error")})
    with pytest.raises(ConnectionFailed):
        MySqlClient(spec())
    assert module.connections[0].closed


def field(name, type_code, length=0, flags=0, scale=0, charsetnr=255):
    return SimpleNamespace(name=name, type_code=type_code, length=length, flags=flags, scale=scale, charsetnr=charsetnr)


@pytest.mark.parametrize(
    "described, native",
    [
        (field("a", 1, 1), "tinyint(1)"),
        (field("a", 1, 4), "tinyint"),
        (field("a", 3, 10, flags=32), "int unsigned"),
        (field("a", 3, 5, flags=32 | 64), "int(5) unsigned zerofill"),
        (field("a", 8, 20), "bigint"),
        (field("a", 246, 12, scale=2), "decimal(10,2)"),
        (field("a", 246, 39, flags=32, scale=10), "decimal(38,10) unsigned"),
        (field("a", 246, 6), "decimal(5,0)"),
        (field("a", 5, 22, scale=31), "double"),
        (field("a", 5, 10, scale=5), "double(10,5)"),
        (field("a", 4, 7, flags=32, scale=3), "float(7,3) unsigned"),
        (field("a", 4, 12, scale=31), "float"),
        (field("a", 4, 12, flags=32, scale=31), "float unsigned"),
        (field("a", 16, 1, flags=32), "bit(1)"),
        (field("a", 10, 10), "date"),
        (field("a", 12, 26, scale=6), "datetime(6)"),
        (field("a", 7, 19), "timestamp"),
        (field("a", 11, 10, scale=31), "time(6)"),
        (field("a", 253, 80), "varchar(20)"),
        (field("a", 254, 12), "char(3)"),
        (field("a", 253, 16, charsetnr=63), "varbinary(16)"),
        (field("a", 254, 4, charsetnr=63), "binary(4)"),
        (field("a", 252, 1020), "tinytext"),
        (field("a", 252, 262140), "text"),
        (field("a", 252, 67108860), "mediumtext"),
        (field("a", 252, 4294967295), "longtext"),
        (field("a", 252, 65535, charsetnr=63), "blob"),
        (field("a", 254, 12, flags=256), "varchar(3)"),
        (field("a", 245, 4294967295, charsetnr=63), "json"),
        (field("a", 255, 4294967295, charsetnr=63), "geometry"),
        (field("a", 6, 0, charsetnr=63), "unknown"),
    ],
)
def test_describe_query_names_types(driver, described, native):
    module = driver({"LIMIT 0": [described]})
    assert MySqlClient(spec()).describe_query("SELECT a FROM t -- why") == [("a", native, True)]
    assert module.connections[0].log[-1] == "SELECT * FROM (\nSELECT a FROM t -- why\n) AS q LIMIT 0"


def test_describe_query_knows_what_cannot_be_null(driver):
    driver({"LIMIT 0": [field("a", 3, 11, flags=1)]})
    assert MySqlClient(spec()).describe_query("SELECT 1") == [("a", "int", False)]


class Client:
    def __init__(self, rows=()):
        self.answer = list(rows)
        self.asked: list[str] = []
        self.closed = False

    def rows(self, sql):
        self.asked.append(sql)
        return self.answer

    def describe_query(self, sql):
        return [("a", "int", True)]

    def close(self):
        self.closed = True


def side(client, table=None, query=None):
    return MySqlSide(client, Relation(table=table, query=query), "erp: t")


def test_columns_of_a_table_from_a_catalog_that_sends_bytes():
    client = Client(
        [
            (b"db", b"t", b"name", b"varchar(20)", b"YES", "2"),  # a pipeline may send the position as text
            (b"db", b"t", b"id", b"int unsigned", b"NO", 1),
        ]
    )
    columns = side(client, table=("t",)).columns()
    assert [(c.name, c.type.native, c.nullable) for c in columns] == [
        ("id", "int unsigned", False),
        ("name", "varchar(20)", True),
    ]
    assert "table_schema = DATABASE()" in client.asked[0] and "ORDER BY" not in client.asked[0]


def test_the_table_spelled_as_asked_wins():
    rows = [
        ("db", "orders", "a", "int", "YES", 1),
        ("db", "Orders", "b", "int", "YES", 1),
    ]
    assert [c.name for c in side(Client(rows), table=("db", "Orders")).columns()] == ["b"]
    # A server that ignores case stores one spelling only.
    assert [c.name for c in side(Client(rows[:1]), table=("DB", "ORDERS")).columns()] == ["a"]


def test_a_table_that_is_not_there():
    with pytest.raises(ConnectionFailed, match=r"erp: t: The table wasn't found.*db\.gone"):
        side(Client(), table=("db", "gone")).columns()
    with pytest.raises(ConfigError, match=r"database\.table"):
        side(Client(), table=("a", "b", "c")).columns()


def test_columns_of_a_query():
    assert [c.name for c in side(Client(), query="SELECT 1 AS a").columns()] == ["a"]


def test_tables_of_a_database():
    client = Client(
        [
            ("db", "t", "t", "b", "text", "YES", 2),
            ("db", "t", "t", "a", "bit(1)", "NO", 1),
            ("db", "t", "T", "other", "int", "NO", 1),  # a catalog that ignores case joins these too
        ]
    )
    tables = MySqlSide.tables(client, "`db`")
    assert [(c.name, c.type.family) for c in tables["t"]] == [("a", Family.BOOLEAN), ("b", Family.TEXT)]
    assert list(tables) == ["t"] and "'BASE TABLE'" in client.asked[0]


def test_primary_keys_in_key_order():
    client = Client([("db", "t", "a", 2), ("db", "t", "b", 1), ("db", "u", "id", 1)])
    assert MySqlSide.primary_keys(client, "db") == {"t": ["b", "a"], "u": ["id"]}
    assert "'PRIMARY'" in client.asked[0]


def test_a_schema_is_a_database():
    with pytest.raises(ConfigError, match="a schema is a database"):
        MySqlSide.tables(Client(), "db.dbo")


def test_clock():
    now = side(Client([("2026-12-26 12:00:00.000001", "2026-12-26 10:00:00.000000")]), table=("t",)).now()
    assert now.utcoffset().total_seconds() == 7200 and now.hour == 12
