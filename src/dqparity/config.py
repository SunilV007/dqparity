"""Reads settings and check files, or dicts of the same shape, into the types in model.py."""

from __future__ import annotations

import difflib
import re
import zoneinfo
from collections.abc import Collection, Iterator, Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import date, datetime, timedelta
from decimal import Decimal, InvalidOperation
from functools import cache
from pathlib import Path
from typing import Any, cast

import yaml

from .errors import ConfigError
from .model import (
    METRICS,
    TOTALS,
    CheckSpec,
    ConnectionSpec,
    CutoffSpec,
    ExpectSpec,
    HistorySpec,
    JoinSpec,
    PartSpec,
    Relation,
    RuleSpec,
    Settings,
    SideSpec,
    Status,
    TableSpec,
    Tolerance,
)

_SETTINGS_FILES = ("dqparity.yml", "dqparity.yaml")
_YAML_SUFFIXES = (".yml", ".yaml")

_SETTINGS_KEYS = ("connections", "results", "defaults")
_RESULTS_KEYS = ("schema", "prefix")
_CONNECTION_KEYS = (
    "fabric_connection",
    "type",
    "server",
    "database",
    "port",
    "auth",
    "driver",
    "unity_connection",
    "encrypt",
    "trust_server_certificate",
    "read_only_replica",
    "ca_file",
)
_TYPES = {
    "sqlserver": "sqlserver",
    "postgres": "postgres",
    "postgresql": "postgres",
    "mysql": "mysql",
    "mariadb": "mysql",
}
_DRIVERS = {"sqlserver": ("odbc", "jdbc"), "postgres": ("psycopg",), "mysql": ("pymysql",)}
_PIPELINE_DRIVERS = ("pipeline", "copy")  # they read through a Fabric connection
_TABLE_KEYS = (
    "name",
    "source",
    "target",
    "keys",
    "cutoff",
    "time_zone",
    "columns",
    "checks",
    "on_fail",
    "recheck",
    "show_values",
    "show_keys",
    "expect",
    "rules",
)
_NESTED_KEYS = {
    "source": ("connection", "table", "query", "copy", "power_query", "filter"),
    "target": ("connection", "table", "query", "filter"),
    "cutoff": ("column", "lag", "at"),
    "columns": ("rename", "ignore"),
}
# A table has only one of each of these, so a check file's choice removes the default's other choice.
_WHAT = ("table", "query", "copy", "power_query")
_ALTERNATIVES = {"source": _WHAT, "target": ("table", "query"), "cutoff": ("lag", "at")}
_CHECK_KEYS = {
    "schema": ("severity", "types", "extra_columns"),
    "row_count": ("severity", "tolerance"),
    "duplicates": ("severity", "columns", "sample"),
    "totals": ("severity", "tolerance", "columns", "metrics"),
    "rows": ("severity", "tolerance", "columns", "sample", "max_rows"),
}
_EXPECT_KEYS = (
    "union",
    "join",
    "where",
    "keep_latest",
    "where_latest",
    "distinct",
    "columns",
    "group_by",
    "totals",
    "tolerance",
    "history",
)
_HISTORY_KEYS = ("from", "to", "current", "end", "step", "gaps")
_PART_KEYS = ("table", "query", "columns", "where")
_JOIN_KEYS = ("table", "query", "on", "how", "where", "many")
_RULE_KEYS = ("unique", "not_null", "allowed", "between", "refers_to", "conditions", "fresh")
_REFERENCE_KEYS = ("table", "column", "where")
_VALUES_NAMED = 5
_PLAIN_NAME = re.compile(r"[A-Za-z_]\w*")
_LEVELS = ("fail", "warn", "ignore")

_AUTH_FORMS = (
    ("user", "password"),
    ("tenant_id", "client_id", "client_secret"),
    ("access_token",),
    ("fabric_connection",),
)
_SECRET_SETTINGS = ("password", "client_secret", "access_token")
_SECRET_FORMS = (("key_vault", "secret"), ("scope", "key"), ("env",))
_SECRET_HELP = '{key_vault: "https://x.vault.azure.net/", secret: name}, {scope: name, key: name} or {env: NAME}'

_VARIABLE = re.compile(r"\$\$\{|\$\{([^}]*)\}")
_DURATION = re.compile(r"\s*(\d+)\s*([smhd])\s*")
_STEP = re.compile(r"\s*(\d+)\s*(us|ms|s|m|h|d)\s*")
_STEP_UNITS = {
    "us": "MICROSECOND",
    "ms": "MILLISECOND",
    "s": "SECOND",
    "m": "MINUTE",
    "h": "HOUR",
    "d": "DAY",
}
_DURATION_UNITS = {"s": "seconds", "m": "minutes", "h": "hours", "d": "days"}
# What gives another value each time it is calculated, so that the expected value can't be known.
_CHANGING = re.compile(
    r"\b(?:(?:rand|randn|random|uuid|shuffle|now|current_timestamp|current_date|curdate|localtimestamp"
    r"|monotonically_increasing_id|spark_partition_id|input_file_name)\s*\(|current_timestamp\b|current_date\b)",
    re.IGNORECASE,
)
_ORDERED = re.compile(r"\s(?:asc|desc)\s*$", re.IGNORECASE)
_ISO_DATE = re.compile(r"\d{4}-\d{2}-\d{2}")
_ZONE_NAME = re.compile(r"[A-Za-z0-9_+\-/]+")
_NAME_PART = re.compile(
    r"""\s*(?: \[(?P<bracket>(?:[^\]]|\]\])*)\]
            | `(?P<backtick>(?:[^`]|``)*)`
            | "(?P<double>(?:[^"]|"")*)"
            | (?P<bare>[^.\[\]`"]+) )\s*(?P<end>\.|$)""",
    re.VERBOSE,
)
# What each kind of SQL quotes, by the opening character. Possessive repeats keep an unclosed quote from being
# tried over and over.
_PLAIN = re.compile(r"""'[^']*+'|"[^"]*+\"""")
_ESCAPED = re.compile(r"""'(?:[^'\\]++|\\.)*+'|"(?:[^"\\]++|\\.)*+\"""", re.DOTALL)
_BACKTICKED = re.compile(r"`[^`]*+`")
_BRACKETED = re.compile(r"\[(?:[^\]]++|\]\])*+\]")
_E_STRING = re.compile(r"""'(?:[^'\\]++|\\.|'')*+'""", re.DOTALL)  # PostgreSQL's E'...'
_DOLLAR_TAG = re.compile(r"\$(?:[^\W\d]\w*+)?\$")
_LINE_END = re.compile(r"[^\r\n]*+")
_BLOCK_MARK = re.compile(r"/\*|\*/")
_SQL_START = re.compile(r"""[;'"`\[#$]|--|/\*""")


@dataclass(frozen=True)
class _Sql:
    """What one kind of SQL can hide a semicolon in."""

    quotes: Mapping[str, re.Pattern[str]]
    nested: bool = True  # block comments nest
    postgres: bool = False  # E'...' and $tag$...$tag$
    mysql: bool = False  # "#" comments, "--" needs a space after it, and /*! ... */ is run


_SPARK_SQL = _Sql({"'": _ESCAPED, '"': _ESCAPED, "`": _BACKTICKED})
_DATABASE_SQL = {
    "sqlserver": _Sql({"'": _PLAIN, '"': _PLAIN, "[": _BRACKETED}),
    "postgres": _Sql({"'": _PLAIN, '"': _PLAIN}, postgres=True),
    "mysql": _Sql({"'": _ESCAPED, '"': _ESCAPED, "`": _BACKTICKED}, nested=False, mysql=True),
}


class _Loader(yaml.SafeLoader):
    """Safe YAML that refuses a repeated key instead of silently keeping the last one."""

    def construct_mapping(self, node: yaml.MappingNode, deep: bool = False) -> dict[Any, Any]:
        seen: set[str] = set()
        for key, _ in node.value:
            if isinstance(key, yaml.ScalarNode) and key.tag != "tag:yaml.org,2002:merge":
                if key.value in seen:
                    raise yaml.constructor.ConstructorError(None, None, f"{key.value} appears twice", key.start_mark)
                seen.add(key.value)
        return super().construct_mapping(node, deep)


class _Section:
    """One mapping in a config document. Its readers record problems instead of raising."""

    def __init__(self, data: Mapping[Any, Any], origin: str, path: str, problems: list[str]) -> None:
        self.data = data
        self.origin = origin
        self.path = path
        self.problems = problems

    def where(self, key: Any = None) -> str:
        if key is None:
            return self.path
        return f"{self.path}.{key}" if self.path else str(key)

    def problem(self, key: Any, message: str) -> None:
        path = self.where(key)
        self.problems.append(f"{self.origin}: {path} {message}" if path else f"{self.origin}: {message}")

    def check_keys(self, allowed: Collection[str]) -> None:
        for key in self.data:
            if key in allowed:
                continue
            close = difflib.get_close_matches(str(key), allowed, n=1)
            hint = f"Did you mean {close[0]}?" if close else f"The settings here are {', '.join(allowed)}."
            self.problem(key, f"isn't a setting. {hint}")

    def child(self, key: Any, value: Any, allowed: Collection[str] | None = None) -> _Section | None:
        if not isinstance(value, Mapping):
            self.problem(key, "must be a group of settings (name: value).")
            return None
        section = _Section(value, self.origin, self.where(key), self.problems)
        if allowed is not None:
            section.check_keys(allowed)
        return section

    def section(self, key: str, allowed: Collection[str] | None = None) -> _Section | None:
        value = self.data.get(key)
        return None if value is None else self.child(key, value, allowed)

    def name_value(self, key: Any, value: Any) -> str | None:
        """A value that names something, with help for the words YAML turns into booleans."""
        if isinstance(value, bool):
            self.problem(
                key,
                f"was read by YAML as {str(value).lower()}, because a bare yes, no, on or off means true or false. "
                "Put quotes around the name.",
            )
        elif not isinstance(value, str) or not value.strip():
            self.problem(key, "must be a non-empty text. Put quotes around it if it looks like a number.")
        else:
            return value
        return None

    def text(self, key: str) -> str | None:
        value = self.data.get(key)
        return None if value is None else self.name_value(key, value)

    def names(self, key: str) -> tuple[str, ...] | None:
        value = self.data.get(key)
        if value is None:
            return None
        if not isinstance(value, list | tuple):
            self.problem(key, "must be a list, such as [first, second].")
            return None
        names = [self.name_value(f"{key}[{index}]", item) for index, item in enumerate(value)]
        found = tuple(name for name in names if name is not None)
        if len({name.casefold() for name in found}) < len(found):
            self.problem(key, "lists the same name twice.")
        return found

    def flag(self, key: str, default: bool) -> bool:
        value = self.data.get(key)
        if value is None:
            return default
        if not isinstance(value, bool):
            self.problem(key, "must be true or false.")
            return default
        return value

    def choice(self, key: str, options: Sequence[str], default: str | None) -> Any:
        value = self.data.get(key)
        if value is None:
            return default
        if value not in options:
            self.problem(key, f"must be one of {', '.join(options)}.")
            return default
        return value

    def positive(self, key: str) -> int | None:
        value = self.data.get(key)
        if value is None:
            return None
        if isinstance(value, bool) or not isinstance(value, int) or value < 1:
            self.problem(key, "must be a whole number above 0.")
            return None
        return value


def split_name(text: str) -> tuple[str, ...]:
    """Split a dotted name. Dots inside [], backticks or double quotes belong to the name."""
    parts: list[str] = []
    position = 0
    while True:
        match = _NAME_PART.match(text, position)
        part = ""
        if match:
            if match["bracket"] is not None:
                part = match["bracket"].replace("]]", "]")
            elif match["backtick"] is not None:
                part = match["backtick"].replace("``", "`")
            elif match["double"] is not None:
                part = match["double"].replace('""', '"')
            else:
                part = match["bare"].strip()
        if not match or not part:
            raise ConfigError(f"{text!r} isn't a table name. Write it like schema.table or [my schema].[a.b].")
        parts.append(part)
        position = match.end()
        if not match["end"]:
            return tuple(parts)


def parse_tolerance(value: Any) -> Tolerance:
    """A number is an absolute tolerance; a text ending in % is a percentage of the source value."""
    text = value.strip() if isinstance(value, str) else value
    percent = isinstance(text, str) and text.endswith("%")
    if percent:
        text = text[:-1].strip()
    number = _decimal(text)
    if number is None or number < 0:
        raise ConfigError(f"{value!r} isn't a tolerance. Use a number of 0 or more, or a percentage such as 0.5%.")
    return Tolerance(percent=number) if percent else Tolerance(absolute=number)


def _decimal(value: Any) -> Decimal | None:
    if isinstance(value, bool) or not isinstance(value, int | float | str | Decimal):
        return None
    try:
        number = Decimal(str(value))
    except InvalidOperation:
        return None
    return number if number.is_finite() else None


def parse_duration(value: Any) -> timedelta:
    """A whole number with a unit: 30s, 15m, 2h or 1d."""
    if isinstance(value, timedelta):
        return value
    match = _DURATION.fullmatch(value) if isinstance(value, str) else None
    if match:
        try:
            return timedelta(**{_DURATION_UNITS[match[2]]: int(match[1])})
        except OverflowError:
            pass
    raise ConfigError(f"{value!r} isn't a duration. Use a whole number followed by s, m, h or d, such as 15m.")


def find_settings(checks: str | Path | Mapping | Sequence) -> Path | None:
    """The settings file in the folder of the checks, or one folder up."""
    if isinstance(checks, str | Path):
        path = _local_path(checks)
        folder = (path if path.is_dir() else path.parent).resolve()
        candidates = (directory / name for directory in (folder, folder.parent) for name in _SETTINGS_FILES)
        return next((candidate for candidate in candidates if candidate.is_file()), None)
    if isinstance(checks, Mapping):
        return None
    return next((found for item in checks if (found := find_settings(item))), None)


def load_settings(source: str | Path | Mapping | None, variables: Mapping[str, str] | None = None) -> Settings:
    """Read the settings file. With no source there are no connections and results aren't saved."""
    if source is None:
        return Settings(connections={})
    problems: list[str] = []
    data: Any = source
    origin = "settings"
    if not isinstance(source, Mapping):
        path = _local_path(source)
        origin = path.name
        documents = [document for document in _read_yaml(path, origin, problems) if document is not None]
        if len(documents) > 1:
            problems.append(f"{origin}: a settings file holds one document. Remove the --- lines.")
        data = documents[0] if documents else {}
    settings = Settings(connections={})
    if isinstance(data, Mapping):
        settings = _settings(_Section(_substitute(data, variables, origin, problems), origin, "", problems))
    else:
        problems.append(f"{origin}: the file must hold settings (name: value).")
    _raise_if_any(problems)
    return settings


def _settings(root: _Section) -> Settings:
    root.check_keys(_SETTINGS_KEYS)
    connections: dict[str, ConnectionSpec] = {}
    group = root.section("connections")
    if group:
        for name, value in group.data.items():
            named = group.name_value(name, name)
            section = group.child(name, value, _CONNECTION_KEYS)
            if named and section:
                connections[named] = _connection(named, section)
    results = root.section("results", _RESULTS_KEYS)
    schema, prefix = None, Settings.results_prefix
    if results:
        schema = results.text("schema")
        written = results.data.get("prefix")
        if isinstance(written, str) and re.fullmatch(r"\w*", written):
            prefix = written
        elif written is not None:
            results.problem("prefix", "may hold only letters, digits and underscores.")
    defaults = root.section("defaults", [key for key in _TABLE_KEYS if key not in ("name", "expect", "rules")])
    if defaults:
        for key, allowed in _NESTED_KEYS.items():
            defaults.section(key, allowed)
    return Settings(
        connections=connections,
        results_schema=schema,
        results_prefix=prefix,
        save_results="results" in root.data,
        defaults=defaults.data if defaults else {},
    )


def _connection(name: str, section: _Section) -> ConnectionSpec:
    """One connection: a Fabric connection, a server, or on Databricks a Unity Catalog connection."""
    if section.data.get("fabric_connection") is not None:
        return _fabric_connection(name, section)
    unity = section.data.get("unity_connection") is not None
    kind = _database_type(section)
    server, port = _server(section, kind)
    if section.data.get("database") is None:
        section.problem("database", "is missing. Say which database to read.")
    if unity:
        for key in ("server", "port", "auth", "ca_file"):
            if key in section.data:
                section.problem(key, "isn't used with unity_connection, which holds the server and sign-in. Remove it.")
    else:
        if section.data.get("server") is None:
            section.problem("server", "is missing. Give the server, fabric_connection, or unity_connection.")
        if kind == "sqlserver" and "ca_file" in section.data:
            section.problem("ca_file", "is only used for postgres and mysql. Remove it.")
        if kind not in (None, "sqlserver") and "read_only_replica" in section.data:
            section.problem("read_only_replica", "is only used for sqlserver. Remove it.")
    return ConnectionSpec(
        name=name,
        server=server,
        database=section.text("database") or "",
        port=port,
        auth="entra" if unity else _auth(section, kind),
        driver=_driver(section, kind),
        unity_connection=section.text("unity_connection"),
        type=kind or "sqlserver",
        ca_file=section.text("ca_file"),
        **_options(section),
    )


def _fabric_connection(name: str, section: _Section) -> ConnectionSpec:
    """A connection that Fabric describes. Its type is only known after signing in."""
    for key in ("server", "port", "auth", "type", "unity_connection"):
        if key in section.data:
            section.problem(key, "isn't used with fabric_connection, which holds it. Remove it.")
    drivers = ("auto", *(driver for of_type in _DRIVERS.values() for driver in of_type), *_PIPELINE_DRIVERS)
    return ConnectionSpec(
        name=name,
        database=section.text("database") or "",
        driver=section.choice("driver", drivers, "auto"),
        type=None,
        fabric_connection=section.text("fabric_connection"),
        ca_file=section.text("ca_file"),
        **_options(section),
    )


def _options(section: _Section) -> dict[str, Any]:
    return {
        "encrypt": section.flag("encrypt", True),
        "trust_server_certificate": section.flag("trust_server_certificate", False),
        "read_only_replica": section.flag("read_only_replica", False),
    }


def _database_type(section: _Section) -> Any:
    """sqlserver, postgres or mysql, or None when what is written is none of them."""
    written = section.data.get("type")
    if written is None:
        return "sqlserver"
    kind = _TYPES.get(written) if isinstance(written, str) else None
    if kind is None:
        section.problem(
            "type", f"must be one of {', '.join(_TYPES)}. Any other database can be read with fabric_connection."
        )
    return kind


def _driver(section: _Section, kind: str | None) -> Any:
    written = section.data.get("driver")
    if written in _PIPELINE_DRIVERS:
        section.problem("driver", f"is {written}, which only works with fabric_connection. Remove it.")
        return "auto"
    if kind is None:  # the type is already reported, and says which drivers there are
        return "auto"
    return section.choice("driver", ("auto", *_DRIVERS[kind]), "auto")


def _server(section: _Section, kind: str | None) -> tuple[str, int | None]:
    """The server and port, also when written together: host,port for SQL Server, host:port for the others."""
    server = section.text("server") or ""
    port = section.positive("port")
    if any(mark in server for mark in (";", "=", "@", "://")):
        section.problem("server", "must be only the server's name, not a connection string.")
        return "", port
    if kind in (None, "sqlserver"):
        server, separator, written = server.removeprefix("tcp:").partition(",")
    elif "," in server:
        section.problem("server", "has a comma. Write the port as host:port, or in port.")
        return "", port
    elif server.startswith("["):  # an IPv6 address
        server, _, rest = server[1:].partition("]")
        _, separator, written = rest.partition(":")
    elif server.count(":") == 1:
        server, separator, written = server.partition(":")
    else:
        separator = written = ""
    if separator:
        if port is not None:
            section.problem("port", "is given twice: in server and in port. Keep one.")
        elif written.strip().isdecimal():
            port = int(written)
        else:
            mark = "comma" if separator == "," else "colon"
            section.problem("server", f"has something other than a port number after the {mark}.")
    return server.strip(), port


def _auth(connection: _Section, kind: str | None) -> Any:
    """Entra, or one of the sign-in forms with its secrets as references. Values never appear in messages."""
    value = connection.data.get("auth")
    entra = kind in (None, "sqlserver")
    allowed = _AUTH_FORMS if entra else (("user", "password"), ("fabric_connection",))
    forms = ", ".join("{" + ", ".join(form) + "}" for form in allowed)
    one_of = f"{'entra or ' if entra else ''}one of {forms}"
    if value is None or value == "entra":
        if not entra:
            connection.problem(
                "auth", f"{'is missing' if value is None else 'is entra'}. A {kind} server needs {one_of}."
            )
        return "entra"
    if not isinstance(value, Mapping):
        connection.problem("auth", f"must be {one_of}.")
        return "entra"
    section = _Section(value, connection.origin, connection.where("auth"), connection.problems)
    form = next((form for form in allowed if set(form) & set(value)), None)
    if form is None or set(value) - set(form):
        section.check_keys([key for keys in allowed for key in keys])
        section.problem(None, f"must be {'entra or ' if entra else ''}exactly one of {forms}.")
        return "entra"
    for key in form:
        if key not in value:
            section.problem(key, "is missing.")
        elif key in _SECRET_SETTINGS:
            _check_secret(section, key, value[key])
        else:
            section.name_value(key, value[key])
    return {key: dict(item) if isinstance(item, Mapping) else item for key, item in value.items()}


def _check_secret(auth: _Section, key: str, value: Any) -> None:
    if not isinstance(value, Mapping):
        auth.problem(
            key,
            "can't be written in the file, because config files get copied and committed. "
            f"Point to the secret instead: {_SECRET_HELP}.",
        )
    elif not any(
        set(value) == set(form) and all(isinstance(value[part], str) for part in form) for form in _SECRET_FORMS
    ):
        auth.problem(key, f"must be {_SECRET_HELP}.")


def load_checks(
    checks: str | Path | Mapping | Sequence, settings: Settings, variables: Mapping[str, str] | None = None
) -> list[TableSpec]:
    """Read every check document and report all problems in all of them together."""
    problems: list[str] = []
    specs: list[TableSpec] = []
    origins: dict[str, str] = {}
    for origin, default_name, data in _documents(checks, problems):
        if not isinstance(data, Mapping):
            problems.append(f"{origin}: a check must hold settings (name: value).")
            continue
        root = _Section(_substitute(data, variables, origin, problems), origin, "", problems)
        spec = _table(root, default_name, settings)
        if spec is None:
            continue
        key = spec.name.casefold()
        if key in origins:
            problems.append(
                f"{origin}: name {spec.name} is already used in {origins[key]}. Give each table its own name."
            )
        origins.setdefault(key, origin)
        specs.append(spec)
    _raise_if_any(problems)
    return specs


def _documents(checks: Any, problems: list[str]) -> Iterator[tuple[str, str | None, Any]]:
    """(where it came from, default table name, document) for every check."""
    items = [checks] if isinstance(checks, str | Path | Mapping) else list(checks)
    if not items:
        problems.append("checks: there is nothing to check. Give a check file, a folder or a dict.")
    for number, item in enumerate(items, 1):
        if isinstance(item, Mapping):
            name = item.get("name")
            yield (name if isinstance(name, str) else f"check {number}"), None, item
            continue
        path = _local_path(item)
        if not path.is_dir():
            yield from _file_documents(path, path.name, problems)
            continue
        files = sorted(
            (found.relative_to(path).as_posix(), found)
            for found in path.rglob("*")
            if found.suffix.lower() in _YAML_SUFFIXES
            and found.name.lower() not in _SETTINGS_FILES
            # Hidden folders hold copies, such as .ipynb_checkpoints.
            and not any(part.startswith(".") for part in found.relative_to(path).parts)
        )
        if not files:
            problems.append(f"{path.name}: the folder has no check files (.yml or .yaml).")
        for label, found in files:
            yield from _file_documents(found, label, problems)


def _file_documents(path: Path, label: str, problems: list[str]) -> Iterator[tuple[str, str, Any]]:
    before = len(problems)
    documents = _read_yaml(path, label, problems)
    filled = [(number, document) for number, document in enumerate(documents, 1) if document is not None]
    if not filled and len(problems) == before:
        problems.append(f"{label}: the file is empty.")
    for number, document in filled:
        origin = label if len(documents) == 1 else f"{label} (document {number})"
        yield origin, path.stem, document


def _read_yaml(path: Path, label: str, problems: list[str]) -> list[Any]:
    try:
        return list(yaml.load_all(path.read_text(encoding="utf-8-sig"), Loader=_Loader))
    except FileNotFoundError:
        problems.append(f"{label}: the file doesn't exist. Check the path.")
    except yaml.MarkedYAMLError as error:
        # str(error) quotes the offending line, which could hold a password.
        mark = error.problem_mark
        line = f" on line {mark.line + 1}" if mark else ""
        problems.append(f"{label}: isn't valid YAML{line}: {error.problem}.")
    except (OSError, ValueError, yaml.YAMLError) as error:
        problems.append(f"{label}: can't be read: {error}.")
    return []


def _substitute(value: Any, variables: Mapping[str, str] | None, origin: str, problems: list[str]) -> Any:
    """Replace ${name} in every text of a document."""

    def replace(match: re.Match[str]) -> str:
        name = match[1]
        if name is None:
            return "${"
        if variables is None or name not in variables:
            problems.append(f"{origin}: ${{{name}}} has no value. Pass {name} in variables.")
            return match[0]
        return str(variables[name])

    def walk(item: Any) -> Any:
        if isinstance(item, str):
            return _VARIABLE.sub(replace, item)
        if isinstance(item, Mapping):
            return {walk(key): walk(child) for key, child in item.items()}
        if isinstance(item, list | tuple):
            return [walk(child) for child in item]
        return item

    return walk(value)


def _merge(defaults: Mapping[str, Any], document: Mapping[str, Any]) -> dict[str, Any]:
    """The check file over the defaults. Groups merge setting by setting; everything else is replaced."""
    merged = dict(defaults)
    for key, value in document.items():
        base = merged.get(key)
        if key in _NESTED_KEYS and isinstance(base, Mapping) and isinstance(value, Mapping):
            alternatives = _ALTERNATIVES.get(key, ())
            if set(alternatives) & set(value):
                base = {name: item for name, item in base.items() if name not in alternatives}
            merged[key] = {**base, **value}
        else:
            merged[key] = value
    # A default such as {lag: 15m} only applies to tables that say which column to cut on.
    cutoff = merged.get("cutoff")
    if "cutoff" not in document and isinstance(cutoff, Mapping) and "column" not in cutoff:
        del merged["cutoff"]
    return merged


def _table(document: _Section, default_name: str | None, settings: Settings) -> TableSpec | None:
    """The table of one document, or None when it has problems."""
    before = len(document.problems)
    document.check_keys(_TABLE_KEYS)
    root = _Section(_merge(settings.defaults, document.data), document.origin, "", document.problems)
    name = root.text("name") or default_name
    if name is None:
        root.problem("name", "is missing. A check given as a dict needs one.")
    union = _union(root)
    if union:
        if root.data.get("source") is not None:
            root.problem("source", "isn't used with expect.union, which names the sources. Remove one of them.")
        source: SideSpec | None = SideSpec(union[0].relation)
    elif document.data.get("rules") is not None and not {"source", "expect", "checks"} & set(document.data):
        return _only_rules(root, name, settings, before)
    else:
        source = _side(root, "source", settings)
    target = _side(root, "target", settings)
    rules = _rules(root, target, settings)
    keys = root.names("keys") or ()
    rename, ignore = _columns(root)
    cutoff = _cutoff(root, rename)
    time_zone = _time_zone(root)
    checks = _checks(root)
    on_fail = root.choice("on_fail", ("stop", "continue"), "stop")
    recheck, recheck_wait = _recheck(root)
    expect = _expect(root, source, union, keys, rename)
    if expect and expect.totals and not keys:
        keys = tuple(name for name in expect.group_by if name.casefold() not in {i.casefold() for i in ignore})
    # The totals of a group aren't a single person's or order's values.
    show_values = root.flag("show_values", bool(expect and expect.totals))
    show_keys = root.flag("show_keys", True)
    if len(root.problems) > before or name is None or source is None or target is None:
        return None
    return TableSpec(
        name=name,
        source=source,
        target=target,
        keys=keys,
        cutoff=cutoff,
        time_zone=time_zone,
        rename=rename,
        ignore=ignore,
        checks=checks,
        stop_on_fail=on_fail == "stop",
        recheck=recheck,
        recheck_wait=recheck_wait,
        show_values=show_values,
        show_keys=show_keys,
        expect=expect,
        rules=rules,
    )


def _only_rules(root: _Section, name: str | None, settings: Settings, before: int) -> TableSpec | None:
    """A table that isn't compared with anything. The defaults for comparing don't concern it."""
    target = _side(root, "target", settings)
    rules = _rules(root, target, settings)
    on_fail = root.choice("on_fail", ("stop", "continue"), "stop")
    recheck, recheck_wait = _recheck(root)
    keys, time_zone = root.names("keys") or (), _time_zone(root)
    show_values, show_keys = root.flag("show_values", False), root.flag("show_keys", True)
    if len(root.problems) > before or name is None or target is None:
        return None
    return TableSpec(
        name=name,
        source=target,
        target=target,
        checks=(),
        rules=rules,
        stop_on_fail=on_fail == "stop",
        recheck=recheck,
        recheck_wait=recheck_wait,
        keys=keys,
        time_zone=time_zone,
        show_values=show_values,
        show_keys=show_keys,
    )


def _rules(root: _Section, target: SideSpec | None, settings: Settings) -> tuple[RuleSpec, ...]:
    """The rules of a table: those that fail it, and those under warn."""
    section = root.section("rules", (*_RULE_KEYS, "warn"))
    if section is None:
        return ()
    connection = target.connection if target else None
    found = _rules_in(section, Status.FAIL, _sql_rules(connection, settings))
    milder = section.section("warn", _RULE_KEYS)
    if milder:
        found += _rules_in(milder, Status.WARN, _sql_rules(connection, settings))
    if not found and not section.problems:
        section.problem(None, f"is empty. The rules are {', '.join(_RULE_KEYS)}.")
    return tuple(found)


def _rules_in(section: _Section, severity: Status, sql_rules: tuple[_Sql, ...]) -> list[RuleSpec]:
    found: list[RuleSpec] = []

    def add(kind: Any, name: str, *columns: str, **given: Any) -> None:
        found.append(RuleSpec(kind, name, columns, severity, **given))

    def each(key: str) -> Iterator[tuple[_Section, str, Any]]:
        """The columns that a kind of rule is given for, and what it says about each."""
        group = section.section(key)
        for column, value in (group.data if group else {}).items():
            assert group is not None
            if group.name_value(column, column):
                yield group, column, value

    unique = section.data.get("unique")
    together: list[Any] = [] if unique is None else [unique]
    if isinstance(unique, list | tuple) and _is_nested(unique):
        together = list(unique)
    for index, names in enumerate(together):
        path = f"unique[{index}]" if _is_nested(unique) else "unique"
        columns = _column_names(section, path, names)
        if columns:
            are = "is unique" if len(columns) == 1 else "are unique together"
            add("unique", f"{', '.join(columns)} {are}", *columns)
    if section.data.get("not_null") is not None:
        for column in _column_names(section, "not_null", section.data["not_null"]):
            add("not_null", f"{column} always has a value", column)
    for group, column, values in each("allowed"):
        given = [value for value in values if value is not None] if isinstance(values, list | tuple) else []
        if not given:
            group.problem(column, "must be a list of the values it may have, such as [paid, open].")
            continue
        more = f" or {len(given) - _VALUES_NAMED} more" if len(given) > _VALUES_NAMED else ""
        named = ", ".join(str(value) for value in given[:_VALUES_NAMED])
        add("allowed", f"{column} is {'one of ' if len(given) > 1 else ''}{named}{more}", column, values=tuple(given))
    for group, column, limits in each("between"):
        if not isinstance(limits, list | tuple) or len(limits) != 2 or all(limit is None for limit in limits):
            group.problem(column, "must be the lowest and highest value, such as [0, 100]. One of them can be null.")
            continue
        low, high = limits
        if low is not None and high is not None and type(low) is type(high) and low > high:
            group.problem(column, "has the higher value first.")
        between = f"between {low} and {high}" if None not in limits else ""
        between = between or (f"at least {low}" if high is None else f"at most {high}")
        add("between", f"{column} is {between}", column, values=(low, high))
    for group, column, there in each("refers_to"):
        other = _reference(group, column, there)
        if other:
            relation, name, only = other
            add("refers_to", f"{column} is in {relation.what}.{name}{only}", column, other=relation, other_column=name)
    for group, column, age in each("fresh"):
        try:
            duration = parse_duration(age)
        except ConfigError as error:
            group.problem(column, f"is wrong: {error}")
            continue
        written = age if isinstance(age, str) else str(duration)
        add("fresh", f"the newest {column} is at most {_in_words(written)} old", column, age=duration)
    for name, condition in _conditions(section, "conditions", sql_rules):
        add("conditions", name, sql=condition)
    return found


def _is_nested(value: Any) -> bool:
    """A list with a list in it, for several rules in place of one."""
    return isinstance(value, list | tuple) and any(isinstance(item, list | tuple) for item in value)


def _column_names(section: _Section, path: str, value: Any) -> tuple[str, ...]:
    """One column or a list of them."""
    if isinstance(value, str):
        value = [value]
    return _Section({path: value}, section.origin, section.path, section.problems).names(path) or ()


def _in_words(duration: str) -> str:
    """Such as "2 days" for 2d."""
    match = _DURATION.fullmatch(duration)
    if not match:
        return duration
    unit = _DURATION_UNITS[match[2]]
    return f"{match[1]} {unit.removesuffix('s') if match[1] == '1' else unit}"


def _reference(group: _Section, column: str, there: Any) -> tuple[Relation, str, str] | None:
    """The table and column that hold the values, given as schema.table.column or a group, and the filter in words."""
    conditions: tuple[tuple[str, str], ...] = ()
    if isinstance(there, Mapping):
        section = group.child(column, there, _REFERENCE_KEYS)
        assert section is not None
        table, name = section.text("table"), section.text("column") or column
        conditions = _conditions(section, "where")
        if table is None:
            section.problem("table", "is missing.")
            return None
    else:
        written = group.name_value(column, there)
        if written is None:
            return None
        table, name = written, ""
    try:
        parts = split_name(table)
    except ConfigError as error:
        group.problem(column, f"is wrong: {error}")
        return None
    if not name:
        if len(parts) < 2:
            group.problem(column, "must name the table and its column, such as gold.dim_customer.customer_id.")
            return None
        *rest, name = parts
        parts = tuple(rest)
    where = " AND ".join(f"({condition}\n)" for _, condition in conditions) or None
    said = f", where {' and '.join(words for words, _ in conditions)}" if conditions else ""
    return Relation(table=parts, filter=where), name, said


def _expect(
    root: _Section,
    source: SideSpec | None,
    union: tuple[PartSpec, ...],
    keys: tuple[str, ...],
    rename: Mapping[str, str],
) -> ExpectSpec | None:
    """What a transformed table should hold. The rules are Spark SQL over the input."""
    section = root.section("expect", _EXPECT_KEYS)
    if section is None:
        return None
    if source is not None:
        relation = source.relation
        if source.connection is not None or relation.copy is not None or relation.power_query is not None:
            root.problem(
                "source",
                "must be a table or query of the lakehouse or catalog when expect is used. Check the load from a "
                "connection on its own, and the transformation from the table it was loaded into.",
            )
    if rename:
        root.problem("columns.rename", "isn't used with expect. Write new_name: old_name under expect.columns.")
    columns = _expressions(section, "columns")
    latest = section.names("keep_latest") or ()
    for index, column in enumerate(latest):
        if _expression(section, f"keep_latest[{index}]", column) and _ORDERED.search(column):
            section.problem(f"keep_latest[{index}]", "has asc or desc. The row with the highest value is kept.")
    if latest and not keys:
        root.problem("keys", "is missing. keep_latest keeps one row for each of the keys.")
    after = _conditions(section, "where_latest")
    if after and not latest:
        section.problem("where_latest", "needs keep_latest. Use where for a filter on all rows.")
    distinct = section.flag("distinct", False)
    group_by, totals = _groups(section), _expressions(section, "totals")
    if bool(group_by) != bool(totals):
        missing, given = ("totals", "group_by") if group_by else ("group_by", "totals")
        section.problem(missing, f"is missing. A summed table needs both {missing} and {given}.")
    if totals:
        if columns or latest or distinct:
            section.problem(
                None,
                "has columns, keep_latest or distinct beside totals. Check the cleaned table on its own, then sum it.",
            )
        elif {name.casefold() for name in group_by} & {name.casefold() for name in totals}:
            section.problem("totals", "has a name that group_by has too.")
        elif keys and {name.casefold() for name in keys} - {name.casefold() for name in group_by}:
            root.problem(
                "keys", "names a column that isn't in expect.group_by. Leave keys out: the groups are the keys."
            )
    tolerance = Tolerance()
    if section.data.get("tolerance") is not None:
        try:
            tolerance = parse_tolerance(section.data["tolerance"])
        except ConfigError as error:
            section.problem("tolerance", str(error))
    history = _history(section)
    if history and totals:
        section.problem("history", "isn't used with totals.")
    if history and not keys:
        root.problem("keys", "is missing. A history table has several versions of each key.")
    target = root.data.get("target")
    if history and isinstance(target, Mapping) and target.get("connection") is not None:
        section.problem("history", "needs a table of the lakehouse or catalog, not one behind a connection.")
    return ExpectSpec(
        history=history,
        union=union,
        joins=_joins(section),
        group_by=group_by,
        totals=totals,
        tolerance=tolerance,
        columns=columns,
        where=_conditions(section, "where"),
        keep_latest=latest,
        where_latest=after,
        distinct=distinct,
    )


def _history(section: _Section) -> HistorySpec | None:
    """The columns that say when a version was valid."""
    group = section.section("history", _HISTORY_KEYS)
    if group is None:
        return None
    start, end, current = group.text("from"), group.text("to"), group.text("current")
    for key, name in (("from", start), ("to", end)):
        if name is None and group.data.get(key) is None:
            group.problem(key, "is missing. Name the column that holds it, such as valid_from or valid_to.")
    is_column = current is None or _PLAIN_NAME.fullmatch(current.strip()) is not None
    if current is not None:
        current = current.strip() if is_column else _expression(group, "current", current)
    written = _moment(group.data["end"]) if group.data.get("end") is not None else None
    no_end = written if isinstance(written, date) else None
    if group.data.get("end") is not None and no_end is None:
        group.problem("end", "must be the date that stands for no end, such as 2999-12-31.")
    step = group.data.get("step")
    match = _STEP.fullmatch(step) if isinstance(step, str) else None
    if step is not None and match is None:
        group.problem("step", "must be a time such as 1d, 1s, 1ms or 1us: how long after an end the next one starts.")
    if start is None or end is None:
        return None
    return HistorySpec(
        start=start,
        end=end,
        current=current,
        current_is_column=is_column,
        no_end=no_end,
        step_sql=f"'{match[1]}' {_STEP_UNITS[match[2]]}" if match else None,
        gaps=group.choice("gaps", _LEVELS, "fail"),
    )


def _expressions(section: _Section, key: str) -> dict[str, str]:
    """Column names with a Spark SQL expression for each."""
    group = section.section(key)
    found: dict[str, str] = {}
    if group:
        for name, sql in group.data.items():
            written = _expression(group, name, group.name_value(name, sql))
            if group.name_value(name, name) and written:
                found[name] = written
        if len({name.casefold() for name in found}) < len(found):
            section.problem(key, "lists the same column twice.")
    return found


def _groups(section: _Section) -> dict[str, str]:
    """The groups of a summed table: columns of the input, or names with an expression for each."""
    if isinstance(section.data.get("group_by"), Mapping):
        return _expressions(section, "group_by")
    return {name: "`" + name.replace("`", "``") + "`" for name in section.names("group_by") or ()}


def _rows_of(section: _Section) -> Relation | None:
    """The table or query of a source or a join. Spark reads it, as it reads the source of every transformation."""
    table, query = section.text("table"), section.text("query")
    if (table is None) == (query is None):
        section.problem(None, "needs a table or a query, and not both.")
        return None
    if query is not None:
        if _has_semicolon(query, _SPARK_SQL):
            section.problem("query", "has a semicolon. Only one statement is allowed, so remove it.")
        return Relation(query=query)
    try:
        return Relation(table=split_name(table or ""))
    except ConfigError as error:
        section.problem("table", f"is wrong: {error}")
        return None


def _union(root: _Section) -> tuple[PartSpec, ...]:
    """The sources of a table that is made from several."""
    written = root.data.get("expect")
    if not isinstance(written, Mapping) or written.get("union") is None:
        return ()
    section = _Section(written, root.origin, root.where("expect"), root.problems)
    union = written["union"]
    if isinstance(union, list | tuple):
        names = section.names("union") or ()
        union = {name: name for name in names}
    if not isinstance(union, Mapping) or len(union) < 2:
        section.problem("union", "must name at least two sources: a list of tables, or name: table for each.")
        return ()
    group = _Section(union, root.origin, section.where("union"), root.problems)
    parts = []
    for name, value in union.items():
        part = group.child(name, {"table": value} if isinstance(value, str) else value, _PART_KEYS)
        if part is None or not group.name_value(name, name):
            continue
        relation = _rows_of(part)
        columns, where = _expressions(part, "columns"), _conditions(part, "where")
        if relation:
            parts.append(PartSpec(name, relation, columns, where))
    return tuple(parts)


def _joins(section: _Section) -> tuple[JoinSpec, ...]:
    group = section.section("join")
    joins = []
    for name, value in (group.data if group else {}).items():
        assert group is not None
        if isinstance(value, Mapping):
            value = {"on" if key is True else key: item for key, item in value.items()}  # YAML reads a bare on as true
        join = group.child(name, value, _JOIN_KEYS)
        if join is None or not group.name_value(name, name):
            continue
        if not _PLAIN_NAME.fullmatch(name):
            group.problem(name, "must be a short name of letters and digits, since expressions use it: name.column.")
            continue
        relation = _rows_of(join)
        on = join.data.get("on")
        if isinstance(on, list | tuple) or (isinstance(on, str) and _PLAIN_NAME.fullmatch(on.strip())):
            columns = (on.strip(),) if isinstance(on, str) else join.names("on") or ()
            quoted = ["`" + column.replace("`", "``") + "`" for column in columns]
            on = " AND ".join(f"{column} = {name}.{column}" for column in quoted)
        if not on:
            join.problem("on", "is missing. Give the column that both have, or a condition such as id = c.customer_id.")
        condition = _expression(join, "on", join.name_value("on", on)) if on else None
        how = join.choice("how", ("left", "inner"), "left")
        where, many = _conditions(join, "where"), join.flag("many", False)
        if relation and condition:
            joins.append(JoinSpec(name, relation, condition, how, where, many))
    if len({join.name.casefold() for join in joins}) < len(joins):
        section.problem("join", "uses the same name twice.")
    return tuple(joins)


def _conditions(section: _Section, key: str, sql_rules: tuple[_Sql, ...] | None = None) -> tuple[tuple[str, str], ...]:
    """One condition, a list of them, or conditions under a name of their own. All must hold.

    With `sql_rules` they are in the SQL of a database, and may use the current time.
    """
    written = section.data.get(key)
    if written is None:
        return ()
    if isinstance(written, Mapping):
        items = [(str(name), f"{key}.{name}", value) for name, value in written.items()]
    elif isinstance(written, list | tuple):
        items = [("", f"{key}[{index}]", value) for index, value in enumerate(written)]
    else:
        items = [("", key, written)]
    found = []
    for name, path, value in items:
        written = section.name_value(path, value)
        if sql_rules is None:
            condition = _expression(section, path, written)
        elif written and all(_has_semicolon(written, rule) for rule in sql_rules):
            section.problem(path, "has a semicolon. Give one expression, without it.")
            continue
        else:
            condition = written
        if condition:
            found.append((name or " ".join(condition.split()), condition))
    return tuple(found)


def _expression(section: _Section, path: str, sql: str | None) -> str | None:
    """A Spark SQL expression that gives the same value each time."""
    if sql is None:
        return None
    if _has_semicolon(sql, _SPARK_SQL):
        section.problem(path, "has a semicolon. Give one expression, without it.")
        return None
    changing = _CHANGING.search(_BACKTICKED.sub("``", _ESCAPED.sub("''", sql)))
    if changing:
        section.problem(
            path,
            f"uses {changing[0].rstrip('( ')}, which gives another value on every run, so nothing can be compared with "
            "it. Use a fixed value, or put the column under columns.ignore.",
        )
        return None
    return sql


def _side(root: _Section, key: str, settings: Settings) -> SideSpec | None:
    if root.data.get(key) is None:
        root.problem(key, "is missing. Give it a table or a query.")
        return None
    section = root.section(key, _NESTED_KEYS[key])
    if section is None:
        return None
    connection = section.text("connection")
    if connection is not None and connection not in settings.connections:
        known = ", ".join(sorted(settings.connections)) or "none"
        section.problem("connection", f"is {connection}, which isn't in the settings file. Known connections: {known}.")
    allowed = [word for word in _WHAT if word in _NESTED_KEYS[key]]
    if sum(section.data.get(word) is not None for word in allowed) != 1:
        more = "" if len(allowed) == 2 else " (or copy, or power_query)"
        section.problem(None, f"needs a table or a query{more}, and not both.")
    table = None
    written = section.text("table")
    if written is not None:
        try:
            table = split_name(written)
        except ConfigError as error:
            section.problem("table", f"is wrong: {error}")
    query = section.text("query")
    condition = section.text("filter")
    copy = power_query = None
    if "copy" in allowed:
        power_query = section.text("power_query")
        copy = section.data.get("copy")
    if copy is not None:
        problem = copy_problem(copy)
        if problem:
            section.problem("copy", problem)
        if connection is not None:
            section.problem("connection", "isn't used with copy, which holds its own. Remove it.")
    spec = settings.connections.get(connection or "")
    if power_query is not None and spec is not None and not spec.fabric_connection:
        section.problem("connection", "must be a fabric_connection for power_query.")
    # The filter of copied rows is Spark's.
    rules = _sql_rules(None if copy is not None or power_query is not None else connection, settings)
    for setting, sql in (("query", query), ("filter", condition)):
        if sql is not None and all(_has_semicolon(sql, rule) for rule in rules):
            section.problem(setting, "has a semicolon. Only one statement is allowed, so remove it.")
    relation = Relation(table=table, query=query, filter=condition, copy=copy, power_query=power_query)
    return SideSpec(relation, connection)


_COPY_KEYS = ("source", "translator", "enableStaging")
# Settings of a Copy's source that would change something, or run something else than a read.
_WRITING = ("sqlreaderquery", "oraclereaderquery", "storedprocedure", "deletefilesaftercompletion", "precopyscript")
_SECRET_NAME = re.compile(r"password|passwd|pwd|token|secret|authorization|signature|credential|header|keys?$")
_SECRET_VALUE = re.compile(r"(?i)\b(sig|password|pwd|accountkey|sharedaccesskey)=|\bbearer\s")
_STATEMENT = re.compile(
    r"\s*(insert|update|delete|merge|drop|create|alter|truncate|exec|execute|call|grant|revoke)\b", re.IGNORECASE
)


def copy_problem(copy: Any) -> str | None:
    """Why the source part of a Copy activity can't be kept in a file or run, if it can't."""
    source = copy.get("source") if isinstance(copy, Mapping) else None
    if not isinstance(source, Mapping) or not source.get("type") or set(copy) - set(_COPY_KEYS):
        return "must hold a Copy's source, with its type, and only translator and enableStaging beside it."
    found: list[str] = []

    def walk(value: Any) -> None:
        if isinstance(value, Mapping):
            for name, item in value.items():
                low = str(name).casefold()
                if item in (None, "", False, [], {}):
                    continue
                if any(word in low for word in _WRITING):
                    found.append(f"has {name}, which dqparity doesn't run: it only reads")
                elif low != "firstrowasheader" and _SECRET_NAME.search(low):
                    found.append(f"has {name}, which may hold a secret and so isn't kept in a file")
                elif low == "requestmethod" and str(item).upper() != "GET":
                    found.append(f"sends a {item} request, and dqparity only reads")
                elif low == "query" and isinstance(item, str) and (";" in item or _STATEMENT.match(item)):
                    found.append("has a query that isn't a single read")
                walk(item)
        elif isinstance(value, list | tuple):
            for item in value:
                walk(item)
        elif isinstance(value, str) and _SECRET_VALUE.search(value):
            found.append("has a value that looks like a secret and so isn't kept in a file")

    walk({"source": source})
    return f"{found[0]}." if found else None


def _sql_rules(connection: str | None, settings: Settings) -> tuple[_Sql, ...]:
    """The kinds of SQL a side's filter and query may be written in."""
    if connection is None:
        return (_SPARK_SQL,)
    spec = settings.connections.get(connection)
    if spec is None:  # already reported
        return (_DATABASE_SQL["sqlserver"],)
    # A Fabric connection's type isn't known until signing in.
    return (_DATABASE_SQL[spec.type],) if spec.type else tuple(_DATABASE_SQL.values())


def _has_semicolon(sql: str, rules: _Sql) -> bool:
    """Whether a semicolon stands outside quotes and comments. An unclosed quote or comment hides nothing."""
    unclosed: set[object] = set()  # what was opened and never closed: looking again can't find an end either
    position = 0
    while found := _SQL_START.search(sql, position):
        start, mark = found.start(), found[0]
        if mark == ";":
            return True
        end = _skip(sql, start, mark, rules, unclosed)
        position = start + len(mark) if end is None else end
    return False


def _skip(sql: str, start: int, mark: str, rules: _Sql, unclosed: set[object]) -> int | None:
    """Where the quoted text or comment that starts here ends, or None when nothing starts here."""
    if mark == "--":
        spaced = start + 2 >= len(sql) or sql[start + 2] <= " "
        return _line_end(sql, start) if spaced or not rules.mysql else None
    if mark == "#":
        return _line_end(sql, start) if rules.mysql else None
    if mark == "/*":
        if "/*" in unclosed or (rules.mysql and sql.startswith(("!", "M!"), start + 2)):
            return None
        end = _comment_end(sql, start, rules.nested)
        if end is None:
            unclosed.add("/*")
        return end
    if mark == "$":
        tag = _DOLLAR_TAG.match(sql, start) if rules.postgres and not _in_word(sql, start - 1) else None
        if tag is None or tag[0] in unclosed:
            return None
        close = sql.find(tag[0], tag.end())
        if close < 0:
            unclosed.add(tag[0])
            return None
        return close + len(tag[0])
    pattern = rules.quotes.get(mark)
    if rules.postgres and mark == "'" and start and sql[start - 1] in "eE" and not _in_word(sql, start - 2):
        pattern = _E_STRING
    if pattern is None or (pattern, mark) in unclosed:
        return None
    quoted = pattern.match(sql, start)
    if quoted is None:
        unclosed.add((pattern, mark))
        return None
    return quoted.end()


def _in_word(sql: str, index: int) -> bool:
    return index >= 0 and (sql[index].isalnum() or sql[index] in "_$")


def _line_end(sql: str, start: int) -> int:
    line = _LINE_END.match(sql, start)
    assert line is not None  # it matches empty text too
    return line.end()


def _comment_end(sql: str, start: int, nested: bool) -> int | None:
    if not nested:
        close = sql.find("*/", start + 2)
        return None if close < 0 else close + 2
    depth = 0
    for mark in _BLOCK_MARK.finditer(sql, start):
        depth += 1 if mark[0] == "/*" else -1
        if not depth:
            return mark.end()
    return None


def _columns(root: _Section) -> tuple[dict[str, str], frozenset[str]]:
    section = root.section("columns", _NESTED_KEYS["columns"])
    if section is None:
        return {}, frozenset()
    rename: dict[str, str] = {}
    group = section.section("rename")
    if group:
        for old, new in group.data.items():
            source = group.name_value(old, old)
            target = group.name_value(old, new)
            if source and target:
                rename[source] = target
        if len({target.casefold() for target in rename.values()}) < len(rename):
            section.problem("rename", "gives two source columns the same target name.")
    return rename, frozenset(section.names("ignore") or ())


def _cutoff(root: _Section, rename: Mapping[str, str]) -> CutoffSpec | None:
    section = root.section("cutoff", _NESTED_KEYS["cutoff"])
    if section is None:
        return None
    source, target = _cutoff_columns(section, rename)
    lag_written, at_written = section.data.get("lag"), section.data.get("at")
    if (lag_written is None) == (at_written is None):
        section.problem(None, "needs lag or at, and not both.")
    lag = None
    if lag_written is not None:
        try:
            lag = parse_duration(lag_written)
        except ConfigError as error:
            section.problem("lag", f"is wrong: {error}")
    at = None
    if at_written is not None:
        at = _moment(at_written)
        if at is None:
            section.problem("at", "must be a date, a date and time such as 2026-12-01T00:00:00, or a number.")
    if source is None or target is None:
        return None
    return CutoffSpec(source, target, lag=lag, at=at)


def _cutoff_columns(cutoff: _Section, rename: Mapping[str, str]) -> tuple[str | None, str | None]:
    column = cutoff.data.get("column")
    if column is None:
        cutoff.problem("column", "is missing. Name the column that says when a row changed.")
        return None, None
    if not isinstance(column, Mapping):
        source = cutoff.name_value("column", column)
        if source is None:
            return None, None
        renamed = {old.casefold(): new for old, new in rename.items()}
        return source, renamed.get(source.casefold(), source)
    both = _Section(column, cutoff.origin, cutoff.where("column"), cutoff.problems)
    both.check_keys(("source", "target"))
    if column.get("source") is None or column.get("target") is None:
        cutoff.problem("column", "needs both source and target.")
    return both.text("source"), both.text("target")


def _moment(value: Any) -> datetime | date | Decimal | None:
    if isinstance(value, date):
        return value
    if not isinstance(value, str):
        return _decimal(value)
    text = value.strip()
    if not _ISO_DATE.match(text):
        return None
    try:
        return date.fromisoformat(text) if _ISO_DATE.fullmatch(text) else datetime.fromisoformat(text)
    except ValueError:
        return None


@cache
def _known_zones() -> frozenset[str]:
    return frozenset(zoneinfo.available_timezones())


def _time_zone(root: _Section) -> str:
    zone = root.text("time_zone") or "UTC"
    if zone == "UTC":
        return zone
    # Windows has no zone database of its own, so there a name can only be checked for its shape.
    known = _known_zones()
    if not _ZONE_NAME.fullmatch(zone) or (known and zone not in known):
        root.problem("time_zone", f"is {zone!r}, which isn't a time zone. Use a name such as Europe/London or UTC.")
    return zone


def _checks(root: _Section) -> tuple[CheckSpec, ...]:
    written = root.data.get("checks")
    if written is None:
        # Rows without keys too: totals can't see a text that changed to another of the same length.
        return tuple(CheckSpec(cast(Any, kind)) for kind in _CHECK_KEYS)
    if not isinstance(written, list | tuple) or not written:
        root.problem("checks", f"must be a list of one or more of {', '.join(_CHECK_KEYS)}.")
        return ()
    checks: list[CheckSpec] = []
    for index, item in enumerate(written):
        check = _check(root, f"checks[{index}]", item)
        if check is None:
            continue
        if any(other.kind == check.kind for other in checks):
            root.problem(f"checks[{index}]", f"repeats {check.kind}. List each check once.")
        checks.append(check)
    return tuple(checks)


def _check(root: _Section, path: str, item: Any) -> CheckSpec | None:
    if isinstance(item, str):
        kind, options = item, None
    elif isinstance(item, Mapping) and len(item) == 1:
        kind, options = next(iter(item.items()))
    else:
        root.problem(path, "must be a check's name, or one name with its settings indented under it.")
        return None
    if kind not in _CHECK_KEYS:
        close = difflib.get_close_matches(str(kind), _CHECK_KEYS, n=1)
        hint = f"Did you mean {close[0]}?" if close else f"The checks are {', '.join(_CHECK_KEYS)}."
        root.problem(path, f"is {kind}, which isn't a check. {hint}")
        return None
    section = root.child(f"{path}.{kind}", {} if options is None else options, _CHECK_KEYS[kind])
    if section is None:
        return None
    tolerance = Tolerance()
    if section.data.get("tolerance") is not None:
        try:
            tolerance = parse_tolerance(section.data["tolerance"])
        except ConfigError as error:
            section.problem("tolerance", f"is wrong: {error}")
    columns = section.names("columns")
    if columns == ():
        section.problem("columns", "is empty. Leave it out to compare every column.")
    totals = section.names("metrics")
    if totals is not None and (not totals or any(name not in TOTALS for name in totals)):
        section.problem("metrics", f"must be one or more of {', '.join(TOTALS)}.")
    return CheckSpec(
        kind=cast(Any, kind),
        metrics=totals,
        severity=Status(section.choice("severity", ("fail", "warn"), "fail")),
        tolerance=tolerance,
        columns=columns,
        sample=section.positive("sample") or CheckSpec.sample,
        max_rows=section.positive("max_rows") or CheckSpec.max_rows,
        types=section.choice("types", _LEVELS, None),
        extra_columns=section.choice("extra_columns", _LEVELS, "ignore"),
    )


def choose_metrics(specs: Sequence[TableSpec], metrics: str | Sequence[str] | None) -> list[TableSpec]:
    """The tables with only the chosen checks. None keeps what the check files say, and "full" is everything.

    A check that a file already sets up keeps its tolerance, columns and severity.
    """
    if metrics is None:
        return list(specs)
    names = [metrics] if isinstance(metrics, str) else list(metrics)
    known = ("full", "totals", *METRICS)
    unknown = [name for name in names if name not in known]
    if unknown or not names:
        close = difflib.get_close_matches(str(unknown[0]), known, n=1) if unknown else []
        hint = f"Did you mean {close[0]}? " if close else ""
        what = f"holds {', '.join(map(str, unknown))}, which isn't a metric" if unknown else "is empty"
        raise ConfigError(f"metrics {what}. {hint}The metrics are {', '.join(METRICS)}; full means all of them.")
    if "full" in names:
        names = list(METRICS)
    totals = None if "totals" in names else tuple(name for name in TOTALS if name in names)
    if totals == TOTALS:
        totals = None
    wanted = {METRICS.get(name, name) for name in names}

    def chosen(spec: TableSpec) -> tuple[CheckSpec, ...]:
        written = {check.kind: check for check in spec.checks}
        kinds = [kind for kind in _CHECK_KEYS if kind in wanted]
        found = [written.get(cast(Any, kind)) or CheckSpec(cast(Any, kind)) for kind in kinds]
        return tuple(replace(check, metrics=totals) if check.kind == "totals" else check for check in found)

    return [replace(spec, checks=chosen(spec)) if spec.compared else spec for spec in specs]


def _recheck(root: _Section) -> tuple[bool, timedelta]:
    value = root.data.get("recheck")
    default = TableSpec.recheck_wait
    if value is None or isinstance(value, bool):
        return value is not False, default
    try:
        return True, parse_duration(value)
    except ConfigError:
        root.problem("recheck", "must be true, false or a wait such as 30s.")
        return True, default


def _local_path(path: str | Path) -> Path:
    try:
        from .platforms import local_path
    except ImportError:
        return Path(path)
    return local_path(path)


def _raise_if_any(problems: list[str]) -> None:
    if problems:
        heading = "There is a problem" if len(problems) == 1 else f"There are {len(problems)} problems"
        raise ConfigError(f"{heading} in the configuration:\n" + "\n".join(f"- {problem}" for problem in problems))
