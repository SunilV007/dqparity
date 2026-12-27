"""Which way a connection is read: signing in, and opening clients and sides."""

from dataclasses import replace

import pytest

from dqparity import connections
from dqparity.connections import FabricConnection, MySqlSide, PostgresSide, SqlServerSide, side_class
from dqparity.errors import ConfigError, ConnectionFailed, LoginFailed, Unreachable
from dqparity.model import ConnectionSpec, Relation, Settings, SideSpec
from dqparity.platforms import Platform

ERP = ConnectionSpec("erp", server="host", database="db")
SHOP = ConnectionSpec("shop", fabric_connection="Shop", type=None)
ID = "11111111-2222-3333-4444-555555555555"


class Client:
    def __init__(self, world, connection):
        self.world = world
        self.connection = connection

    def rows(self, sql):
        self.world.calls.append(sql)
        way = "pipeline" if self.connection.driver == "pipeline" else "direct"
        if self.world.failures.get(way):
            raise self.world.failures[way]
        return [(1,)]

    def close(self):
        self.world.calls.append("close")


class World:
    """A Fabric notebook with one connection, and clients that fail when told to."""

    def __init__(self):
        self.found = FabricConnection(ID, "Shop", "MySql", "db.example.com:3306;shop", False)
        self.wanted = []
        self.opened: list[ConnectionSpec] = []
        self.calls: list[str] = []
        self.failures: dict[str, Exception] = {}

    def fabric(self):
        return self

    def connection(self, wanted):
        self.wanted.append(wanted)
        if isinstance(self.found, Exception):
            raise self.found
        return self.found

    def open_client(self, connection, spark=None):
        self.opened.append(connection)
        way = "pipeline" if connection.driver == "pipeline" else "direct"
        if self.failures.get(f"open {way}"):
            raise self.failures[f"open {way}"]
        return Client(self, connection)


@pytest.fixture
def world(monkeypatch):
    fake = World()
    monkeypatch.setattr(connections, "Fabric", fake.fabric)
    monkeypatch.setattr(connections, "open_client", fake.open_client)
    monkeypatch.setattr(connections, "detect", lambda: Platform("fabric", "w", "n", "r"))
    return fake


@pytest.mark.parametrize("failure", [None, ConnectionFailed("erp: no")])
def test_sign_in_asks_for_one_row_and_always_closes(world, failure):
    if failure:
        world.failures["direct"] = failure
        with pytest.raises(ConnectionFailed):
            connections.sign_in(ERP)
    else:
        assert connections.sign_in(ERP) is ERP
    assert world.calls == ["SELECT 1 AS n", "close"]
    assert world.wanted == []


def test_a_fabric_connection_is_read_directly_when_that_works(world):
    signed_in = connections.sign_in(SHOP)

    assert signed_in == replace(
        SHOP,
        fabric_connection=ID,
        fabric_type="MySql",
        type="mysql",
        server="db.example.com",
        port=3306,
        database="shop",
        auth={"fabric_connection": ID},
    )
    assert world.wanted == ["Shop"] and world.opened == [signed_in]
    assert world.calls == ["SELECT 1 AS n", "close"]


def test_the_id_from_a_notebooks_connections_pane_is_read_directly(world, monkeypatch):
    link = "99999999-8888-7777-6666-555555555555"
    known = world.connection

    def connection(wanted):
        if wanted == link:
            world.wanted.append(wanted)
            raise ConfigError("Fabric found nothing")
        return known(wanted)

    world.connection = connection
    monkeypatch.setattr(connections, "linked_connection", {link: ID}.get)
    signed_in = connections.sign_in(replace(SHOP, fabric_connection=link))

    assert world.wanted == [link, ID]
    assert signed_in.auth == {"fabric_connection": link}  # the sign-in is read by the notebook's ID
    assert signed_in.fabric_connection == ID  # and a pipeline would use the connection's
    with pytest.raises(ConfigError, match="found nothing"):
        monkeypatch.setattr(connections, "linked_connection", lambda wanted: None)
        connections.sign_in(replace(SHOP, fabric_connection=link))


def test_the_database_setting_wins_over_the_connections_path(world):
    assert connections.sign_in(replace(SHOP, database="other")).database == "other"


@pytest.mark.parametrize("driver", ["auto", "pipeline", "copy"])
def test_a_pipeline_cant_switch_to_another_database(world, driver):
    world.found = replace(world.found, gateway=driver == "auto")
    with pytest.raises(
        ConfigError, match=r"only read the Fabric connection's own database, shop.*table: other\.<table>"
    ):
        connections.sign_in(replace(SHOP, database="other", driver=driver))
    assert connections.sign_in(replace(SHOP, database="shop", driver=driver)).database == "shop"

    world.found = replace(world.found, type="SQL", path="erp;shop")
    assert connections.sign_in(replace(SHOP, database="other", driver=driver)).database == "other"


def test_the_fall_back_to_a_pipeline_refuses_another_database_too(world):
    world.failures["direct"] = Unreachable("shop: no way in")
    with pytest.raises(ConfigError, match=r"own database, shop.*couldn't connect by itself either: no way in"):
        connections.sign_in(replace(SHOP, database="other"))


@pytest.mark.parametrize(
    ("fabric_type", "kind"),
    [
        ("SQL", "sqlserver"),
        ("AzureSqlMI", "sqlserver"),
        ("AmazonRdsForSqlServer", "sqlserver"),
        ("PostgreSQL", "postgres"),
        ("AzurePostgreSQL", "postgres"),
        ("MySql", "mysql"),
        ("AzureDatabaseForMySQL", "mysql"),
        ("MariaDBForPipeline", "mysql"),
    ],
)
def test_fabrics_types(world, fabric_type, kind):
    world.found = replace(world.found, type=fabric_type)
    signed_in = connections.sign_in(SHOP)
    assert (signed_in.type, signed_in.fabric_type, signed_in.driver) == (kind, fabric_type, "auto")


@pytest.mark.parametrize(
    ("path", "server", "port", "database"),
    [
        ("host;db", "host", None, "db"),
        ("tcp:host,1433;db", "host", 1433, "db"),
        ("host:5432;db", "host", 5432, "db"),
        ("host\\instance;db", "host\\instance", None, "db"),
        ("[::1]:5432;db", "::1", 5432, "db"),
        ("fe80::1;db", "fe80::1", None, "db"),
    ],
)
def test_the_connections_path(world, path, server, port, database):
    world.found = replace(world.found, type="SQL", path=path)
    signed_in = connections.sign_in(SHOP)
    assert (signed_in.server, signed_in.port, signed_in.database) == (server, port, database)


@pytest.mark.parametrize("path", ["host", "host;"])
def test_a_database_that_nothing_names(world, path):
    world.found = replace(world.found, path=path)
    with pytest.raises(ConfigError, match=r"^shop: the Fabric connection doesn't name a database. Add database"):
        connections.sign_in(SHOP)
    assert world.opened == []
    assert connections.sign_in(replace(SHOP, database="d")).server == "host"


@pytest.mark.parametrize("driver", ["auto", "pipeline", "odbc"])
def test_a_database_without_a_dialect_is_copied(world, driver):
    world.found = replace(world.found, type="Oracle", path="host:1521/service", gateway=True)
    signed_in = connections.sign_in(replace(SHOP, driver=driver))

    assert (signed_in.driver, signed_in.type, signed_in.fabric_type) == ("copy", None, "Oracle")
    assert signed_in.note == "copied to the lakehouse first, because dqparity can't query Oracle itself"
    assert world.opened == []


def test_copy_as_the_settings_ask_has_no_note(world):
    signed_in = connections.sign_in(replace(SHOP, driver="copy"))
    assert (signed_in.driver, signed_in.type, signed_in.note) == ("copy", "mysql", None)
    assert world.opened == []


@pytest.mark.parametrize(
    ("driver", "gateway", "note"),
    [
        ("auto", True, "read through a pipeline, because the Fabric connection uses a gateway"),
        ("pymysql", True, "read through a pipeline, because the Fabric connection uses a gateway"),
        ("pipeline", True, None),
        ("pipeline", False, None),
    ],
)
def test_through_a_pipeline(world, driver, gateway, note):
    world.found = replace(world.found, gateway=gateway)
    signed_in = connections.sign_in(replace(SHOP, driver=driver))

    assert (signed_in.driver, signed_in.note, signed_in.auth) == ("pipeline", note, "entra")
    assert world.opened == [signed_in] and world.calls == ["SELECT 1 AS n", "close"]


@pytest.mark.parametrize(
    ("way", "failure"),
    [
        ("open direct", ConfigError("shop: pymysql isn't installed. Run %pip install pymysql.")),
        ("open direct", ConfigError("shop: No server named db can be found from here.")),
        ("direct", Unreachable("shop: Couldn't reach the server.")),
    ],
)
def test_a_pipeline_when_the_notebook_cannot_connect(world, way, failure):
    world.failures[way] = failure
    signed_in = connections.sign_in(SHOP)

    reason = str(failure).removeprefix("shop: ")
    assert (signed_in.driver, signed_in.auth) == ("pipeline", "entra")
    assert signed_in.note == (
        f"read through a pipeline, because the notebook can't connect by itself ({reason}). "
        "Set driver: pipeline to skip the attempt"
    )


def test_a_refused_login_never_leads_to_another_way(world):
    world.failures["direct"] = LoginFailed("shop: Login failed.")
    with pytest.raises(LoginFailed, match=r"^shop: Login failed\. .*set driver: pipeline"):
        connections.sign_in(SHOP)
    assert [spec.driver for spec in world.opened] == ["auto"]


@pytest.mark.parametrize("failure", [ConnectionFailed("shop: The database wasn't found."), ValueError("odd")])
def test_other_failures_do_not_lead_to_a_pipeline(world, failure):
    world.failures["direct"] = failure
    with pytest.raises(type(failure)):
        connections.sign_in(SHOP)
    assert len(world.opened) == 1


@pytest.mark.parametrize(
    ("piped", "kind"),
    [
        (ConfigError("shop: attach a lakehouse."), ConfigError),
        (LoginFailed("shop: Login failed."), LoginFailed),
        (RuntimeError("Conversion failed for the value 'secret'"), ConnectionFailed),
    ],
)
def test_when_the_pipeline_fails_too_both_reasons_are_given(world, piped, kind):
    world.failures = {"direct": Unreachable("shop: Couldn't reach the server."), "pipeline": piped}
    with pytest.raises(kind) as raised:
        connections.sign_in(SHOP)

    message = str(raised.value)
    assert type(raised.value) is kind and message.startswith(("shop: ", "shop: RuntimeError"))
    assert message.endswith("The notebook couldn't connect by itself either: Couldn't reach the server.")
    assert "secret" not in message


@pytest.mark.parametrize("failure", [ConfigError("shop: not installed."), Unreachable("shop: no route.")])
def test_a_named_driver_is_the_only_way_tried(world, failure):
    world.failures["direct"] = failure
    with pytest.raises(type(failure)):
        connections.sign_in(replace(SHOP, driver="pymysql"))
    assert [spec.driver for spec in world.opened] == ["pymysql"]


def test_a_driver_of_another_database(world):
    with pytest.raises(ConfigError, match="driver odbc can't read MySQL"):
        connections.sign_in(replace(SHOP, driver="odbc"))
    assert world.opened == []


def test_fabric_connection_outside_fabric(monkeypatch):
    monkeypatch.setattr(connections, "detect", lambda: Platform("local", None, None, None))
    with pytest.raises(ConfigError, match=r"^shop: fabric_connection only works in a Fabric notebook"):
        connections.sign_in(SHOP)


@pytest.mark.parametrize("kind", [ConfigError, ConnectionFailed])
def test_a_connection_that_cannot_be_looked_up(world, kind):
    world.found = kind("There is no Fabric connection named Shop.")
    with pytest.raises(kind, match=r"^shop: There is no Fabric connection"):
        connections.sign_in(SHOP)


class Recorded:
    def __init__(self, *args):
        self.args = args


@pytest.fixture
def clients(monkeypatch):
    for name in (
        "OdbcClient",
        "JdbcClient",
        "UnityClient",
        "PipelineClient",
        "PostgresClient",
        "MySqlClient",
        "CopiedSide",
    ):
        monkeypatch.setattr(connections, name, type(name, (Recorded,), {}))
    monkeypatch.setattr(connections, "get_spark", lambda spark=None: spark)


@pytest.mark.parametrize(
    ("changes", "odbc", "spark", "expected"),
    [
        ({"unity_connection": "c"}, True, "s", "UnityClient"),
        ({"unity_connection": "c", "type": "postgres"}, True, "s", "UnityClient"),
        ({}, True, "s", "OdbcClient"),
        ({}, False, "s", "JdbcClient"),
        ({"driver": "jdbc"}, True, "s", "JdbcClient"),
        ({"driver": "odbc"}, False, None, "OdbcClient"),
        ({"driver": "pipeline"}, True, "s", "PipelineClient"),
        ({"driver": "pipeline", "type": "mysql"}, True, "s", "PipelineClient"),
        ({"type": "postgres"}, True, "s", "PostgresClient"),
        ({"type": "mysql", "driver": "pymysql"}, True, "s", "MySqlClient"),
    ],
)
def test_open_client_picks_the_way_to_connect(monkeypatch, clients, changes, odbc, spark, expected):
    monkeypatch.setattr(connections, "find_odbc", lambda: ("module", None) if odbc else None)
    assert type(connections.open_client(replace(ERP, **changes), spark)).__name__ == expected


@pytest.mark.parametrize(
    "changes", [{"unity_connection": "c"}, {"driver": "jdbc"}, {}, {"driver": "copy"}, {"type": None}]
)
def test_open_client_without_a_way_to_connect(monkeypatch, clients, changes):
    monkeypatch.setattr(connections, "find_odbc", lambda: None)
    with pytest.raises(ConfigError, match=r"^erp: "):
        connections.open_client(replace(ERP, **changes))


@pytest.mark.parametrize(
    ("kind", "expected"), [("sqlserver", SqlServerSide), ("postgres", PostgresSide), ("mysql", MySqlSide)]
)
def test_side_class(kind, expected):
    assert side_class(replace(ERP, type=kind)) is expected


@pytest.mark.parametrize(
    ("relation", "label"),
    [(Relation(table=("sales", "orders")), "erp: sales.orders"), (Relation(query="SELECT 1 AS a"), "erp: query")],
)
@pytest.mark.parametrize("kind", ["sqlserver", "postgres", "mysql"])
def test_open_side_on_a_database(monkeypatch, clients, relation, label, kind):
    monkeypatch.setattr(connections, "find_odbc", lambda: ("module", None))
    settings = Settings(connections={"erp": replace(ERP, type=kind)})
    opened = connections.open_side(SideSpec(relation, "erp"), settings)
    assert type(opened) is side_class(settings.connections["erp"])
    assert opened.label == label


def test_open_side_on_a_copied_source(clients):
    connection = replace(ERP, driver="copy", type=None)
    relation = Relation(table=("sales", "orders"))
    opened = connections.open_side(SideSpec(relation, "erp"), Settings(connections={"erp": connection}), "session")
    assert type(opened).__name__ == "CopiedSide"
    assert opened.args == (connection, relation, "erp: sales.orders", "session")


def test_open_side_problems(monkeypatch):
    monkeypatch.setattr(connections, "get_spark", lambda spark=None: None)
    with pytest.raises(ConfigError, match="no Spark session"):
        connections.open_side(SideSpec(Relation(table=("t",))), Settings(connections={}))
    with pytest.raises(ConfigError, match="no connection named erp"):
        connections.open_side(SideSpec(Relation(table=("t",)), "erp"), Settings(connections={}))
    copied = Settings(connections={"erp": replace(ERP, driver="copy")})
    with pytest.raises(ConfigError, match="needs a Spark session"):
        connections.open_side(SideSpec(Relation(table=("t",)), "erp"), copied)
