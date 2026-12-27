import re
import sys
import time
from datetime import UTC, date, datetime, timedelta, timezone
from decimal import Decimal
from textwrap import dedent

import pytest

from dqparity import config
from dqparity.config import find_settings, load_checks, load_settings, parse_duration, parse_tolerance, split_name
from dqparity.errors import ConfigError
from dqparity.model import ConnectionSpec, Relation, Settings, Status, Tolerance

SETTINGS = load_settings({"connections": {"erp": {"server": "host", "database": "db"}}})
BASE = {"name": "orders", "source": {"connection": "erp", "table": "sales.orders"}, "target": {"table": "orders"}}


def write(folder, name, text):
    path = folder / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(dedent(text), encoding="utf-8")
    return path


def one(settings=SETTINGS, variables=None, **changes):
    return load_checks({**BASE, **changes}, settings, variables)[0]


def problems(function, *args, **kwargs):
    with pytest.raises(ConfigError) as raised:
        function(*args, **kwargs)
    return str(raised.value)


MINIMAL = """
    source: {table: a}
    target: {table: b}
"""


def test_the_design_example(tmp_path):
    write(
        tmp_path,
        "dqparity.yml",
        """
        connections:
          erp:
            server: erp-sql.database.windows.net
            database: erp
            auth: entra
        results:
          schema: dq
          prefix: dqparity_
        defaults:
          source: {connection: erp}
          cutoff: {lag: 15m}
        """,
    )
    write(
        tmp_path,
        "checks/orders.yml",
        """
        name: orders
        source: {connection: erp, table: sales.orders, filter: "region_id = 4"}
        target: {table: sales.orders}
        keys: [order_id]
        cutoff:
          column: updated_at
          lag: 15m
        time_zone: UTC
        columns:
          rename: {cust_no: customer_id}
          ignore: [etl_loaded_at]
        checks:
          - schema
          - row_count: {tolerance: 0.5%}
          - totals: {columns: [amount], tolerance: 0.01, severity: warn}
          - rows: {sample: 50}
        on_fail: stop
        recheck: true
        show_values: false
        show_keys: true
        """,
    )
    found = find_settings(tmp_path / "checks")
    assert found == (tmp_path / "dqparity.yml").resolve()
    settings = load_settings(found)
    assert (settings.results_schema, settings.results_prefix, settings.save_results) == ("dq", "dqparity_", True)
    (spec,) = load_checks(tmp_path / "checks", settings)
    assert spec.source.relation == Relation(table=("sales", "orders"), filter="region_id = 4")
    assert spec.source.connection == "erp" and spec.target.connection is None
    assert spec.keys == ("order_id",)
    assert (spec.cutoff.source_column, spec.cutoff.target_column, spec.cutoff.lag) == (
        "updated_at",
        "updated_at",
        timedelta(minutes=15),
    )
    assert spec.rename == {"cust_no": "customer_id"} and spec.ignore == {"etl_loaded_at"}
    schema, count, totals, rows = spec.checks
    assert schema.kind == "schema" and schema.types is None and schema.extra_columns == "ignore"
    assert count.tolerance == Tolerance(percent=Decimal("0.5"))
    assert (totals.columns, totals.tolerance.absolute, totals.severity) == (("amount",), Decimal("0.01"), Status.WARN)
    assert (rows.sample, rows.max_rows) == (50, 200_000)
    assert spec.stop_on_fail and spec.recheck and not spec.show_values and spec.show_keys


def test_defaults_without_a_file():
    settings = load_settings(None)
    assert settings == Settings(connections={})
    assert not settings.save_results


@pytest.mark.parametrize("keys", [[], ["id"]])
def test_every_check_runs_by_default_with_or_without_keys(keys):
    assert [check.kind for check in one(keys=keys).checks] == ["schema", "row_count", "duplicates", "totals", "rows"]


def test_rows_without_keys_is_allowed():
    assert [check.kind for check in one(checks=["rows"]).checks] == ["rows"]


def test_folder_order_documents_and_names(tmp_path):
    write(tmp_path, "b.yml", MINIMAL)
    write(tmp_path, "a.yaml", f"name: first\n{dedent(MINIMAL)}---\nname: second\n{dedent(MINIMAL)}---\n")
    write(tmp_path, "sub/c.yml", MINIMAL)
    write(tmp_path, "dqparity.yml", "connections: {}")
    write(tmp_path, ".ipynb_checkpoints/b.yml", MINIMAL)
    write(tmp_path, "notes.txt", "x")
    assert [spec.name for spec in load_checks(tmp_path, SETTINGS)] == ["first", "second", "b", "c"]


def test_a_list_of_files_and_dicts(tmp_path):
    path = write(tmp_path, "x.yml", MINIMAL)
    assert [spec.name for spec in load_checks([str(path), BASE], SETTINGS)] == ["x", "orders"]


def test_relative_paths(tmp_path, monkeypatch):
    write(tmp_path, "dqparity.yaml", "connections: {}")
    write(tmp_path, "x.yml", MINIMAL)
    monkeypatch.chdir(tmp_path)
    assert load_checks("x.yml", SETTINGS)[0].name == "x"
    assert find_settings("x.yml") == (tmp_path / "dqparity.yaml").resolve()
    assert find_settings([BASE, "x.yml"]) is not None
    assert find_settings(BASE) is None


def test_paths_go_through_platforms(tmp_path, monkeypatch):
    path = write(tmp_path, "x.yml", MINIMAL)
    platforms = type(sys)("dqparity.platforms")
    platforms.local_path = lambda written: path
    monkeypatch.setitem(sys.modules, "dqparity.platforms", platforms)
    assert load_checks("Files/x.yml", SETTINGS)[0].name == "x"


def test_names_must_be_unique(tmp_path):
    write(tmp_path, "a/orders.yml", MINIMAL)
    write(tmp_path, "b/Orders.yml", MINIMAL)
    message = problems(load_checks, tmp_path, SETTINGS)
    assert "b/Orders.yml: name Orders is already used in a/orders.yml" in message


def test_every_problem_in_every_file_is_listed(tmp_path):
    write(tmp_path, "a.yml", "source: {table: a}\ntarget: {table: b}\nbogus: 1\non_fail: never\n")
    write(tmp_path, "b.yml", "source: [\n")
    write(tmp_path, "c.yml", "")
    write(tmp_path, "d.yml", "- a list")
    message = problems(load_checks, tmp_path, SETTINGS)
    assert message.startswith("There are 5 problems in the configuration:")
    for part in (
        "a.yml: bogus isn't a setting.",
        "a.yml: on_fail must be one of stop, continue.",
        "b.yml: isn't valid YAML on line",
        "c.yml: the file is empty.",
        "d.yml: a check must hold settings",
    ):
        assert part in message


def test_missing_and_empty_places(tmp_path):
    assert "nope.yml: the file doesn't exist" in problems(load_checks, tmp_path / "nope.yml", SETTINGS)
    assert "the folder has no check files" in problems(load_checks, tmp_path, SETTINGS)
    assert "nothing to check" in problems(load_checks, [], SETTINGS)


def test_a_repeated_key_is_an_error(tmp_path):
    write(tmp_path, "a.yml", "keys: [a]\nkeys: [b]\n")
    assert "keys appears twice" in problems(load_checks, tmp_path, SETTINGS)


def test_misspelled_setting_gets_a_suggestion(tmp_path):
    path = write(tmp_path, "orders.yml", f"{dedent(MINIMAL)}checks:\n  - schema\n  - totals: {{tolerence: 1}}\n")
    message = problems(load_checks, path, SETTINGS)
    assert "orders.yml: checks[1].totals.tolerence isn't a setting. Did you mean tolerance?" in message


@pytest.mark.parametrize(
    ("changes", "expected"),
    [
        ({"source": None}, "source is missing"),
        ({"target": "orders"}, "target must be a group of settings"),
        ({"target": {}}, "target needs a table or a query, and not both"),
        ({"target": {"table": "a", "query": "SELECT 1 AS x"}}, "not both"),
        ({"target": {"table": "a."}}, "target.table is wrong: 'a.' isn't a table name"),
        ({"source": {"connection": "crm", "table": "a"}}, "isn't in the settings file. Known connections: erp."),
        ({"keys": "id"}, "keys must be a list"),
        ({"keys": ["id", "ID"]}, "keys lists the same name twice"),
        ({"keys": [False]}, "keys[0] was read by YAML as false"),
        ({"keys": [3]}, "keys[0] must be a non-empty text"),
        ({"columns": {"ignore": [True]}}, "columns.ignore[0] was read by YAML as true"),
        ({"columns": {"rename": {True: "b"}}}, "Put quotes around the name"),
        ({"columns": {"rename": {"a": "c", "b": "C"}}}, "the same target name"),
        ({"columns": {"drop": []}}, "columns.drop isn't a setting"),
        ({"cutoff": {"lag": "1m"}}, "cutoff.column is missing"),
        ({"cutoff": {"column": "a"}}, "cutoff needs lag or at, and not both"),
        ({"cutoff": {"column": "a", "lag": "1m", "at": 1}}, "not both"),
        ({"cutoff": {"column": "a", "lag": 15}}, "cutoff.lag is wrong: 15 isn't a duration"),
        ({"cutoff": {"column": "a", "at": "yesterday"}}, "cutoff.at must be a date"),
        ({"cutoff": {"column": "a", "at": "2026-13-01"}}, "cutoff.at must be a date"),
        ({"cutoff": {"column": "a", "at": True}}, "cutoff.at must be a date"),
        ({"cutoff": {"column": {"source": "a"}, "lag": "1m"}}, "cutoff.column needs both source and target"),
        ({"time_zone": "x'); --"}, "isn't a time zone"),
        ({"checks": []}, "checks must be a list of one or more"),
        ({"checks": ["total"]}, "checks[0] is total, which isn't a check. Did you mean totals?"),
        ({"checks": [{"rows": {}, "schema": {}}]}, "checks[0] must be a check's name"),
        ({"checks": ["rows", "rows"]}, "checks[1] repeats rows"),
        ({"checks": [{"rows": 5}]}, "checks[0].rows must be a group"),
        ({"checks": [{"schema": {"tolerance": 1}}]}, "checks[0].schema.tolerance isn't a setting"),
        ({"checks": [{"schema": {"types": "no"}}]}, "types must be one of fail, warn, ignore"),
        ({"checks": [{"rows": {"severity": "error"}}]}, "severity must be one of fail, warn"),
        ({"checks": [{"rows": {"sample": 0}}]}, "sample must be a whole number above 0"),
        ({"checks": [{"rows": {"max_rows": "many"}}]}, "max_rows must be a whole number above 0"),
        ({"checks": [{"totals": {"columns": []}}]}, "columns is empty"),
        ({"checks": [{"totals": {"tolerance": -1}}]}, "tolerance is wrong: -1 isn't a tolerance"),
        ({"recheck": "soon"}, "recheck must be true, false or a wait"),
        ({"show_values": "no"}, "show_values must be true or false"),
    ],
)
def test_invalid_settings_of_a_table(changes, expected):
    assert expected in problems(load_checks, {**BASE, **changes}, SETTINGS)


def test_a_dict_needs_a_name():
    data = {key: value for key, value in BASE.items() if key != "name"}
    assert "check 1: name is missing" in problems(load_checks, data, SETTINGS)


def test_the_zone_database_is_read_once_and_not_for_utc(monkeypatch):
    calls = []
    monkeypatch.setattr("zoneinfo.available_timezones", lambda: calls.append(1) or {"Europe/London"})
    config._known_zones.cache_clear()
    one()
    assert not calls
    for _ in range(3):
        one(time_zone="Europe/London")
    assert len(calls) == 1
    assert "isn't a time zone" in problems(load_checks, {**BASE, "time_zone": "Mars/Base"}, SETTINGS)
    config._known_zones.cache_clear()


@pytest.mark.parametrize(
    ("written", "stop", "recheck", "wait"),
    [
        ({}, True, True, 10),
        ({"on_fail": "continue", "recheck": False}, False, False, 10),
        ({"recheck": "30s"}, True, True, 30),
    ],
)
def test_on_fail_and_recheck(written, stop, recheck, wait):
    spec = one(**written)
    assert (spec.stop_on_fail, spec.recheck, spec.recheck_wait) == (stop, recheck, timedelta(seconds=wait))


@pytest.mark.parametrize(
    ("written", "expected"),
    [
        ("2026-12-01T00:00:00", datetime(2026, 12, 1)),
        ("'2026-12-01T06:30:00'", datetime(2026, 12, 1, 6, 30)),
        ("2026-12-01", date(2026, 12, 1)),
        ("'2026-12-01'", date(2026, 12, 1)),
        ("2026-12-01 00:00:00 +05:30", datetime(2026, 12, 1, tzinfo=timezone(timedelta(hours=5, minutes=30)))),
        ("'2026-12-01T00:00:00Z'", datetime(2026, 12, 1, tzinfo=UTC)),
        ("1200", Decimal(1200)),
        ("12.5", Decimal("12.5")),
    ],
)
def test_cutoff_at(tmp_path, written, expected):
    path = write(tmp_path, "a.yml", f"{dedent(MINIMAL)}cutoff: {{column: c, at: {written}}}\n")
    at = load_checks(path, SETTINGS)[0].cutoff.at
    assert at == expected and type(at) is type(expected)
    if isinstance(expected, datetime):
        assert at.utcoffset() == expected.utcoffset()


def test_cutoff_columns():
    renamed = one(columns={"rename": {"Modified": "changed"}}, cutoff={"column": "modified", "lag": "1h"})
    assert (renamed.cutoff.source_column, renamed.cutoff.target_column) == ("modified", "changed")
    both = one(cutoff={"column": {"source": "a", "target": "b"}, "lag": "1d"})
    assert (both.cutoff.source_column, both.cutoff.target_column) == ("a", "b")


def test_defaults_merge_under_the_check_file():
    settings = load_settings(
        {
            "connections": {"erp": {"server": "h", "database": "d"}},
            "defaults": {"source": {"connection": "erp"}, "cutoff": {"lag": "15m"}, "on_fail": "continue"},
        }
    )
    plain = one(settings, source={"table": "a"})
    assert plain.source.connection == "erp" and plain.cutoff is None and not plain.stop_on_fail
    cut = one(settings, cutoff={"column": "c"}, on_fail="stop")
    assert cut.cutoff.lag == timedelta(minutes=15) and cut.stop_on_fail
    fixed = one(settings, cutoff={"column": "c", "at": 5})
    assert fixed.cutoff.lag is None and fixed.cutoff.at == 5
    assert one(settings, cutoff=None).cutoff is None
    assert "cutoff.column is missing" in problems(load_checks, {**BASE, "cutoff": {"lag": "1m"}}, settings)


def test_a_query_replaces_a_default_table():
    settings = load_settings({"defaults": {"target": {"table": "a"}}})
    spec = one(settings, source={"query": "SELECT 1 AS x"}, target={"query": "SELECT 2 AS x"})
    assert spec.target.relation == Relation(query="SELECT 2 AS x")


@pytest.mark.parametrize(
    "sql",
    ["a = ';'", 'a = ";"', "[a;b] = 1", "a = 'it''s;'", "a = 1 -- not; this", "a = 1 /* nor; this */"],
)
def test_semicolons_inside_quotes_and_comments(sql):
    assert one(source={"connection": "erp", "table": "a", "filter": sql}).source.relation.filter == sql


@pytest.mark.parametrize(("setting", "sql"), [("filter", "a = 1; DROP TABLE t"), ("query", "SELECT 'x' AS y;")])
def test_a_second_statement_is_refused(setting, sql):
    side = {"connection": "erp", setting: sql} | ({"table": "a"} if setting == "filter" else {})
    assert f"source.{setting} has a semicolon" in problems(load_checks, {**BASE, "source": side}, SETTINGS)


def test_backslash_escapes_only_in_spark():
    assert one(target={"table": "a", "filter": r"a = 'it\'s;'"})
    side = {"connection": "erp", "table": "a", "filter": r"a='\'; x"}
    message = problems(load_checks, {**BASE, "source": side}, SETTINGS)
    assert "semicolon" in message


def test_variables():
    spec = one(
        variables={"region": "4", "schema": "sales"},
        source={"connection": "erp", "table": "${schema}.orders", "filter": "r = ${region} AND t = '$${x}'"},
    )
    assert spec.source.relation.table == ("sales", "orders")
    assert spec.source.relation.filter == "r = 4 AND t = '${x}'"
    message = problems(load_checks, {**BASE, "keys": ["${missing}"]}, SETTINGS)
    assert "orders: ${missing} has no value. Pass missing in variables." in message


def test_variables_in_settings():
    data = {"connections": {"erp": {"server": "${host}", "database": "d"}}}
    assert load_settings(data, {"host": "h"}).connections["erp"].server == "h"
    assert "${host} has no value" in problems(load_settings, data)


@pytest.mark.parametrize(
    ("written", "server", "port"),
    [
        ("host", "host", None),
        (r"host\instance", r"host\instance", None),
        ("host,1444", "host", 1444),
        ("tcp:host, 1433", "host", 1433),
    ],
)
def test_server_forms(written, server, port):
    spec = load_settings({"connections": {"a": {"server": written, "database": "d"}}}).connections["a"]
    assert (spec.server, spec.port) == (server, port)
    assert (spec.auth, spec.driver, spec.encrypt) == ("entra", "auto", True)


@pytest.mark.parametrize(
    "auth",
    [
        {"user": "reader", "password": {"env": "PW"}},
        {"tenant_id": "t", "client_id": "c", "client_secret": {"scope": "s", "key": "k"}},
        {"access_token": {"key_vault": "https://x.vault.azure.net/", "secret": "n"}},
        {"fabric_connection": "id"},
    ],
)
def test_auth_forms(auth):
    data = {"connections": {"a": {"server": "h", "database": "d", "auth": auth}}}
    assert load_settings(data).connections["a"].auth == auth


@pytest.mark.parametrize(
    "auth",
    [
        {"user": "reader", "password": "hunter2"},
        {"tenant_id": "t", "client_id": "c", "client_secret": "hunter2"},
        {"access_token": "hunter2"},
    ],
)
def test_plain_secrets_are_refused_without_being_shown(auth):
    message = problems(load_settings, {"connections": {"a": {"server": "h", "database": "d", "auth": auth}}})
    assert "can't be written in the file" in message
    for form in ("key_vault", "scope", "env"):
        assert form in message
    assert "hunter2" not in message


@pytest.mark.parametrize(
    "connection",
    [
        {"auth": "hunter2"},
        {"auth": {"password": {"env": "A"}}},
        {"auth": {"user": "u", "access_token": "hunter2"}},
        {"auth": {"access_token": {"env": "A", "key": "hunter2"}}},
        {"auth": {"pasword": "hunter2"}},
        {"password": "hunter2"},
        {"server": "Server=h;Password=hunter2"},
        {"server": "postgres://reader:hunter2@h"},
        {"server": "reader:hunter2@h", "type": "mysql"},
    ],
)
def test_wrong_sign_in_settings_never_show_values(connection):
    data = {"connections": {"a": {"server": "h", "database": "d", **connection}}}
    assert "hunter2" not in problems(load_settings, data)


def test_broken_yaml_never_quotes_the_line(tmp_path):
    path = write(tmp_path, "dqparity.yml", "password: 'hunter2\n")
    assert "hunter2" not in problems(load_settings, path)


@pytest.mark.parametrize(
    ("data", "expected"),
    [
        ({"connection": {}}, "connection isn't a setting. Did you mean connections?"),
        ({"connections": {"a": {"server": "h"}}}, "connections.a.database is missing"),
        ({"connections": {"a": {"database": "d"}}}, "connections.a.server is missing"),
        ({"connections": {"a": {"unity_connection": "u", "database": "d", "server": "h"}}}, "isn't used with unity"),
        ({"connections": {"a": {"server": "h,1", "port": 2, "database": "d"}}}, "port is given twice"),
        ({"connections": {"a": {"server": "h,x", "database": "d"}}}, "other than a port number"),
        ({"connections": {"a": {"server": "h", "database": "d", "driver": "ado"}}}, "driver must be one of"),
        ({"connections": {True: {"server": "h", "database": "d"}}}, "was read by YAML as true"),
        ({"results": {"prefix": "a-b"}}, "results.prefix may hold only letters"),
        ({"defaults": {"name": "x"}}, "defaults.name isn't a setting"),
        ({"defaults": {"source": {"tabel": "x"}}}, "defaults.source.tabel isn't a setting. Did you mean table?"),
    ],
)
def test_invalid_settings(data, expected):
    assert expected in problems(load_settings, data)


def test_unity_connection():
    data = {"connections": {"a": {"unity_connection": "u", "database": "d"}}}
    assert load_settings(data).connections["a"].unity_connection == "u"


def test_an_empty_results_section_still_saves(tmp_path):
    settings = load_settings(write(tmp_path, "dqparity.yml", "results:\n"))
    assert settings.save_results and settings.results_schema is None


def test_settings_file_must_be_one_mapping(tmp_path):
    assert "one document" in problems(load_settings, write(tmp_path, "a.yml", "results:\n---\nresults:\n"))
    assert "must hold settings" in problems(load_settings, write(tmp_path, "b.yml", "- x"))


@pytest.mark.parametrize(
    ("text", "parts"),
    [
        ("orders", ("orders",)),
        ("sales.orders", ("sales", "orders")),
        (" sales . orders ", ("sales", "orders")),
        ("[my schema].[a.b]", ("my schema", "a.b")),
        ("`a`.`b.c`", ("a", "b.c")),
        ('"a"."b.c"', ("a", "b.c")),
        ("[a]]b].`c``d`", ("a]b", "c`d")),
        ("w.lake.dbo.t", ("w", "lake", "dbo", "t")),
    ],
)
def test_split_name(text, parts):
    assert split_name(text) == parts


@pytest.mark.parametrize("text", ["", "a.", ".a", "a..b", "[a", "[]", "a[b]"])
def test_split_name_refuses(text):
    with pytest.raises(ConfigError, match="isn't a table name"):
        split_name(text)


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (0, Tolerance()),
        (5, Tolerance(absolute=Decimal(5))),
        (0.01, Tolerance(absolute=Decimal("0.01"))),
        ("0.01", Tolerance(absolute=Decimal("0.01"))),
        ("1e-3", Tolerance(absolute=Decimal("0.001"))),
        (" 0.5 % ", Tolerance(percent=Decimal("0.5"))),
    ],
)
def test_parse_tolerance(value, expected):
    assert parse_tolerance(value) == expected


@pytest.mark.parametrize("value", [True, None, -1, "-1%", "%", "lots", float("nan"), float("inf")])
def test_parse_tolerance_refuses(value):
    with pytest.raises(ConfigError, match="isn't a tolerance"):
        parse_tolerance(value)


@pytest.mark.parametrize(
    ("value", "seconds"), [("30s", 30), ("15m", 900), ("2h", 7200), ("1d", 86400), (" 5 m ", 300), ("0s", 0)]
)
def test_parse_duration(value, seconds):
    assert parse_duration(value) == timedelta(seconds=seconds)


@pytest.mark.parametrize("value", ["15", 15, "1.5h", "-1m", "1w", True, "99999999999d"])
def test_parse_duration_refuses(value):
    with pytest.raises(ConfigError, match="isn't a duration"):
        parse_duration(value)


# Connections of version 0.2


def connection(**settings):
    return load_settings({"connections": {"a": settings}}).connections["a"]


def wrong(**settings):
    return problems(load_settings, {"connections": {"a": settings}})


LOGIN = {"user": "reader", "password": {"env": "PW"}}


def test_a_fabric_connection_needs_only_its_name():
    assert connection(fabric_connection="Shop MySQL") == ConnectionSpec("a", fabric_connection="Shop MySQL", type=None)


def test_what_a_fabric_connection_may_also_have():
    spec = connection(
        fabric_connection="id",
        database="d",
        driver="copy",
        encrypt=False,
        trust_server_certificate=True,
        ca_file="Files/ca.pem",
        read_only_replica=True,
    )
    assert (spec.database, spec.driver, spec.ca_file, spec.type) == ("d", "copy", "Files/ca.pem", None)
    assert (spec.encrypt, spec.trust_server_certificate, spec.read_only_replica) == (False, True, True)


@pytest.mark.parametrize("driver", ["auto", "odbc", "jdbc", "psycopg", "pymysql", "pipeline", "copy"])
def test_drivers_of_a_fabric_connection(driver):
    assert connection(fabric_connection="c", driver=driver).driver == driver


@pytest.mark.parametrize(
    ("key", "value"),
    [("server", "h"), ("port", 1), ("auth", "entra"), ("type", "mysql"), ("unity_connection", "u")],
)
def test_what_a_fabric_connection_holds_itself(key, value):
    message = wrong(fabric_connection="c", **{key: value})
    assert f"connections.a.{key} isn't used with fabric_connection, which holds it. Remove it." in message


@pytest.mark.parametrize(
    ("written", "kind"),
    [
        ("sqlserver", "sqlserver"),
        ("postgres", "postgres"),
        ("postgresql", "postgres"),
        ("mysql", "mysql"),
        ("mariadb", "mysql"),
    ],
)
def test_types(written, kind):
    assert connection(type=written, server="h", database="d", auth=LOGIN).type == kind


@pytest.mark.parametrize("written", ["oracle", "Postgres", 5, ["mysql"]])
def test_an_unknown_type(written):
    message = wrong(type=written, server="h", database="d", driver="psycopg")
    assert "type must be one of sqlserver, postgres, postgresql, mysql, mariadb." in message
    assert "fabric_connection" in message and "There is a problem" in message


@pytest.mark.parametrize(
    ("kind", "written", "server", "port"),
    [
        ("postgres", "host:5433", "host", 5433),
        ("mysql", "host", "host", None),
        ("mysql", "[::1]:3307", "::1", 3307),
        ("postgres", "fe80::1", "fe80::1", None),
    ],
)
def test_server_and_port_of_postgres_and_mysql(kind, written, server, port):
    spec = connection(type=kind, server=written, database="d", auth=LOGIN)
    assert (spec.server, spec.port) == (server, port)


@pytest.mark.parametrize(
    ("changes", "expected"),
    [
        ({"server": "h:x"}, "other than a port number after the colon"),
        ({"server": "h:1", "port": 2}, "port is given twice"),
        ({"server": "h,5432"}, "Write the port as host:port"),
        ({"driver": "odbc"}, "driver must be one of auto, psycopg."),
        ({"driver": "pipeline"}, "only works with fabric_connection"),
        ({"read_only_replica": False}, "read_only_replica is only used for sqlserver"),
        ({"auth": None}, "auth is missing. A postgres server needs one of {user, password}, {fabric_connection}."),
        ({"auth": "entra"}, "auth is entra."),
        ({"auth": {"access_token": {"env": "T"}}}, "exactly one of {user, password}, {fabric_connection}."),
        ({"auth": {"user": "u", "password": "hunter2"}}, "can't be written in the file"),
    ],
)
def test_problems_of_a_postgres_server(changes, expected):
    message = wrong(**{"type": "postgres", "server": "h", "database": "d", "auth": LOGIN} | changes)
    assert expected in message and "hunter2" not in message


@pytest.mark.parametrize("kind", ["postgres", "mysql"])
@pytest.mark.parametrize("auth", [LOGIN, {"fabric_connection": "id"}])
def test_auth_and_ca_file_of_postgres_and_mysql(kind, auth):
    spec = connection(type=kind, server="h", database="d", auth=auth, ca_file="ca.pem")
    assert (spec.auth, spec.ca_file) == (auth, "ca.pem")


@pytest.mark.parametrize(
    ("changes", "expected"),
    [
        ({"ca_file": "x"}, "ca_file is only used for postgres and mysql"),
        ({"driver": "pymysql"}, "driver must be one of auto, odbc, jdbc."),
        ({"driver": "copy"}, "only works with fabric_connection"),
    ],
)
def test_problems_of_a_sql_server(changes, expected):
    assert expected in wrong(server="h", database="d", **changes)


def test_all_problems_of_a_connection_are_listed():
    message = wrong(type="mysql", ca_file=5, driver="jdbc")
    assert message.startswith("There are 5 problems")


def test_unity_connections():
    spec = connection(unity_connection="u", database="d", type="postgres")
    assert (spec.type, spec.auth, spec.unity_connection) == ("postgres", "entra", "u")
    # Settings that 0.1 accepted and ignored still load.
    assert connection(unity_connection="u", database="d", driver="auto", encrypt=False).encrypt is False
    assert "ca_file isn't used with unity_connection" in wrong(unity_connection="u", database="d", ca_file="x")


def test_a_connection_of_version_0_1_reads_as_before():
    spec = connection(server="h,1444", database="d", driver="jdbc", read_only_replica=True)
    assert spec == ConnectionSpec("a", server="h", port=1444, database="d", driver="jdbc", read_only_replica=True)


# Semicolons, by the database a side is read from

KINDS = load_settings(
    {
        "connections": {
            "sqlserver": {"server": "h", "database": "d"},
            "postgres": {"type": "postgres", "server": "h", "database": "d", "auth": LOGIN},
            "mysql": {"type": "mysql", "server": "h", "database": "d", "auth": LOGIN},
            "fabric": {"fabric_connection": "c"},
        }
    }
)


def accepted(kind, sql):
    side = {"table": "a", "filter": sql} | ({} if kind == "spark" else {"connection": kind})
    try:
        load_checks({**BASE, "source": side}, KINDS)
    except ConfigError as error:
        assert "source.filter has a semicolon" in str(error)
        return False
    return True


@pytest.mark.parametrize(
    ("kind", "sql"),
    [
        ("sqlserver", "[a]];b] = 1"),
        ("sqlserver", "/* a /* b */ ; */ 1 = 1"),
        ("sqlserver", r"a = 'x\' -- ;"),
        ("postgres", "a = E'it\\';'"),
        ("postgres", "a = e'x'';\\';' AND 1 = 1"),
        ("postgres", "a = $$;$$"),
        ("postgres", "a = $tag$ ; $other$ ; $tag$"),
        ("postgres", "a = $é_1$;$é_1$"),
        ("postgres", "/* /* ; */ ; */ a = 1"),
        ("postgres", '"a;b" = 1 -- ;'),
        ("mysql", "a = 1 # ;"),
        ("mysql", "a = 1 -- ;"),
        ("mysql", "a = 1 --\n"),
        ("mysql", "a = 'it\\';' AND b = \";\\\";\""),
        ("mysql", "`a;b` = 1 /* ; */"),
        ("mysql", "a = 'x'';y'"),
        ("spark", "a = 'it\\';'"),
        ("spark", "/* /* ; */ ; */ a = 1"),
        ("fabric", "a = ';' /* ; */"),
    ],
)
def test_a_semicolon_that_is_quoted_or_commented(kind, sql):
    assert accepted(kind, sql)


@pytest.mark.parametrize(
    ("kind", "sql"),
    [
        ("sqlserver", "a = 1 # ;"),
        ("sqlserver", "a = $$;$$"),
        ("sqlserver", "a = 'x;"),
        ("sqlserver", "[a; b"),
        ("sqlserver", "/* ;"),
        ("postgres", "a = 'x\\'; drop table t"),
        ("postgres", "name'x\\'; drop table t"),
        ("postgres", "a$b$ = 1; select a$b$"),
        ("postgres", "a = $1; select $1"),
        ("postgres", "a = $x$ ;"),
        ("postgres", "/* /* */ ;"),
        ("postgres", "a = 1 # 2; drop table t"),
        ("postgres", "a = E'x\\';"),
        ("mysql", "a = 1--1; drop table t"),
        ("mysql", "a = 1 /* /* */ ; drop table t */"),
        ("mysql", "a = 1 /*! ; drop table t */"),
        ("mysql", "a = 1 /*M! ; drop table t */"),
        ("mysql", "a = 'x\\';"),
        ("mysql", "a = 'x;"),
        ("spark", "a = 1 # ;"),
        ("fabric", "a = 1; drop table t"),
        ("fabric", "a = 'x';"),
    ],
)
def test_a_semicolon_that_ends_a_statement(kind, sql):
    assert not accepted(kind, sql)


def test_a_fabric_connection_is_only_refused_when_every_database_would():
    # A semicolon in a MySQL comment, a PostgreSQL dollar quote and a T-SQL name.
    for sql in ("a = 1 # ;", "a = $$;$$", "[a;] = 1"):
        assert accepted("fabric", sql)


@pytest.mark.parametrize("kind", ["sqlserver", "postgres", "mysql", "spark", "fabric"])
@pytest.mark.parametrize(
    "piece", ["'", '"', "`", "[", "/*", "$$ ", "$a$ ", "\\'", "E'\\", "--", "#", "$aaaaaaaaaa", "]]"]
)
def test_a_long_broken_text_is_read_quickly(kind, piece):
    started = time.perf_counter()
    accepted(kind, piece * (200_000 // len(piece)))
    assert time.perf_counter() - started < 3


@pytest.mark.parametrize(
    ("source", "message"),
    [
        ({"copy": {"source": {"type": "X"}}, "table": "t"}, "not both"),
        ({"copy": {"type": "X"}}, "must hold a Copy's source"),
        ({"copy": {"source": {"type": "X", "apiKey": "k"}}}, "may hold a secret"),
        ({"copy": {"source": {"type": "X", "sqlReaderQuery": "SELECT 1"}}}, "only reads"),
        ({"copy": {"source": {"type": "X"}}, "connection": "c"}, "holds its own"),
        ({"power_query": "1", "connection": "s"}, "must be a fabric_connection"),
    ],
)
def test_wrong_copy_and_power_query_sources(source, message):
    settings = config.load_settings(
        {"connections": {"c": {"fabric_connection": "x"}, "s": {"server": "h", "database": "d"}}}
    )
    with pytest.raises(ConfigError, match=message):
        config.load_checks({"name": "n", "source": source, "target": {"table": "t"}}, settings)


def test_a_target_takes_no_copy_and_a_default_is_replaced():
    settings = config.load_settings({"defaults": {"source": {"table": "t"}}})
    with pytest.raises(ConfigError, match="isn't a setting"):
        config.load_checks({"name": "n", "target": {"power_query": "1"}}, settings)
    check = {"name": "n", "source": {"power_query": 'let a = "x;y" in a', "filter": "n > 1"}, "target": {"table": "t"}}
    relation = config.load_checks(check, settings)[0].source.relation
    assert relation.table is None and relation.what == "power query" and relation.filter == "n > 1"


def test_choosing_metrics():
    spec = one(checks=[{"totals": {"tolerance": 0.5, "metrics": ["max"]}}, "rows"])

    def chosen(metrics):
        (found,) = config.choose_metrics([spec], metrics)
        return [(check.kind, check.metrics) for check in found.checks]

    assert chosen(None) == [("totals", ("max",)), ("rows", None)]
    assert chosen("row_count") == [("row_count", None)]
    assert chosen(["sum", "duplicates", "nulls"]) == [("duplicates", None), ("totals", ("nulls", "sum"))]
    assert chosen(["totals"]) == chosen(list(config.TOTALS)) == [("totals", None)]
    assert [kind for kind, _ in chosen("full")] == ["schema", "row_count", "duplicates", "totals", "rows"]
    assert str(config.choose_metrics([spec], "sum")[0].checks[0].tolerance) == "0.5"


@pytest.mark.parametrize(
    ("metrics", "said"),
    [
        (["row_count", "duplicate"], "holds duplicate, which isn't a metric. Did you mean duplicates?"),
        ("fulll", "Did you mean full?"),
        ([], "metrics is empty"),
        ([3], "holds 3"),
    ],
)
def test_wrong_metrics(metrics, said):
    with pytest.raises(ConfigError, match=re.escape(said)):
        config.choose_metrics([], metrics)


def test_wrong_totals_metrics():
    with pytest.raises(ConfigError, match="must be one or more of nulls, sum, min, max, text_length"):
        one(checks=[{"totals": {"metrics": ["rows"]}}])
