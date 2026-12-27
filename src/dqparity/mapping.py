"""The table map: which Fabric table each source table was loaded into, and checking them without files."""

from __future__ import annotations

import difflib
import re
import tempfile
from collections.abc import Iterator, Mapping, Sequence
from contextlib import closing
from dataclasses import dataclass
from html import escape
from pathlib import Path
from typing import Any

import yaml

from . import config, platforms
from .connections import catalogs, open_client, side_class, sign_in, spark_tables
from .drafting import _QUOTES, APPENDS, _cutoff_column, _flow, _literal, _matches, _qualified, draft_from_pipeline
from .errors import ConfigError, DQParityError, describe
from .model import ConnectionSpec, NotChecked, Settings, TableSpec
from .report import _CELL, one_line

_MATCHED = "matched"
_SET = "set"
_SUGGESTED = "suggested"
_UNMATCHED = "unmatched"
_LEFT_OUT = "left out"
_ORDER = (_UNMATCHED, _SUGGESTED, _LEFT_OUT, _SET, _MATCHED)
_NO_TABLE = "no Fabric table"
_NO_TABLE_THEN = f"{_NO_TABLE} when the map was saved"  # a map file is a snapshot
_UNUSED = "no source table uses it"
_LAYERS = frozenset({"dim", "fact", "stg", "staging", "raw", "bronze", "silver", "gold", "tbl", "t", "src"})
_MAP_KEYS = ("settings", "source_connection", "target_connection", "tables", "not_checked")


@dataclass
class _Entry:
    name: str
    table: str  # the source table's own name
    schema: str  # its schema in the source, "" when it has none
    document: dict[str, Any]  # the words of a check file
    state: str
    reason: str | None = None  # why it is unmatched
    suggestion: str | None = None  # the Fabric table that could be meant
    hint: str | None = None  # a column that could serve as cut-off

    @property
    def source_text(self) -> str:
        source = self.document.get("source")
        written = source.get("table") if isinstance(source, Mapping) else None
        if isinstance(written, str):
            return written
        return _qualified((self.schema, self.table), '"', '"') if self.schema else self.name

    @property
    def target_text(self) -> str | None:
        target = self.document.get("target")
        written = target.get("table") if isinstance(target, Mapping) else None
        return written if isinstance(written, str) else None


class TableMap:
    """One entry per source table: a check as written in a check file, and how sure its Fabric table is."""

    def __init__(
        self,
        settings: Mapping[str, Any],
        entries: list[_Entry],
        *,
        variables: Mapping[str, str] | None = None,
        connection: str | None = None,
        source_label: str = "",
        target_label: str = "",
        target_connection: str | None = None,
        listed: Mapping[tuple[str, ...], Mapping[str, str]] | None = None,
        targets: Sequence[str] = (),
        notes: Sequence[str] = (),
    ) -> None:
        self._settings = dict(settings)
        self._entries = entries
        self._variables = variables
        self._connection = connection
        self._source_label = source_label
        self._target_label = target_label
        self._target_connection = target_connection
        self._listed = dict(listed or {})  # schemas that were listed, with their tables
        self._targets = list(targets)  # every Fabric table that could be used
        self.notes = list(notes)

    def __len__(self) -> int:
        return len(self._entries)

    def __iter__(self) -> Iterator[str]:
        return iter([entry.name for entry in self._entries])

    def __contains__(self, name: object) -> bool:
        return isinstance(name, str) and len(self._matching(name)) == 1

    def __getitem__(self, name: str) -> dict[str, Any]:
        return self._entry(name).document

    def __setitem__(self, name: str, value: str | Mapping[str, Any] | None) -> None:
        self._settle()
        if value is None:
            self._entry(name).state = _LEFT_OUT
        elif isinstance(value, str):
            self._change(self._entry(name), {"target": {"table": value}})
        elif isinstance(value, Mapping):
            if self._matching(name):
                self._change(self._entry(name), value)
            else:
                self._add(name, value)
        else:
            raise ConfigError(f"{name}: give a table name, a dict of check settings, or None to leave it out.")

    def accept(self, *names: str) -> None:
        """Confirm suggested pairs: all of them, or those named."""
        self._settle()
        entries = [self._entry(name) for name in names] if names else self._entries
        for entry in entries:
            if entry.state == _SUGGESTED and entry.suggestion:
                self._change(entry, {"target": {"table": entry.suggestion}})
            elif names and entry.state not in (_MATCHED, _SET):
                raise ConfigError(f"{entry.name} has no suggestion to accept. Set its table: tables[name] = 'x.y'.")

    def save(self, path: str | Path) -> None:
        """Write the map to one YAML file, which `run` and `load_map` read back."""
        self._settle()
        settings = self._loaded_settings(self._variables)
        checked = [entry.document for entry in self._checked()]
        if checked:
            config.load_checks(checked, settings, self._variables)
        not_checked: list[dict[str, Any]] = []
        for unused in self._unused():
            not_checked.append({"target": unused})
        for entry in self._entries:
            if entry.state not in (_MATCHED, _SET):
                found = self._reason(entry)
                item: dict[str, Any] = {"source": entry.source_text, "reason": found}
                if entry.state == _SUGGESTED:
                    item["reason"] = entry.reason or _SUGGESTED
                    item["suggestion"] = entry.suggestion
                item["check"] = entry.document
                not_checked.insert(sum("source" in other for other in not_checked), item)
        header = one_line(f"# dqparity table map: {self._source_label} -> {self._target_label}")
        try:
            lines = [header, f"settings: {_flow(self._settings)}"]
            named = (("source_connection", self._connection), ("target_connection", self._target_connection))
            lines += [f"{key}: {_flow(value)}" for key, value in named if value]
            lines.append("tables:" if checked else "tables: []")
            lines += [f"  - {_flow(document)}" for document in checked]
            lines.append("not_checked:" if not_checked else "not_checked: []")
            lines += [f"  - {_flow(item)}" for item in not_checked]
        except yaml.YAMLError:
            raise ConfigError("The map holds a value that YAML can't write. Use text, numbers and lists.") from None
        path = platforms.local_path(path)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("\n".join(lines) + "\n", encoding="utf-8", newline="\n")

    def for_run(
        self, settings: str | Path | Mapping[str, Any] | Settings | None, variables: Mapping[str, str] | None
    ) -> tuple[Settings, list[TableSpec], list[NotChecked]]:
        """What `run` needs: the settings, the checks of the entries that are settled, and the rest."""
        self._settle()
        variables = self._variables if variables is None else variables
        if settings is None:
            settings = self._loaded_settings(variables)
        elif not isinstance(settings, Settings):
            settings = config.load_settings(settings, variables)
        documents = [entry.document for entry in self._checked()]
        if not documents:
            raise ConfigError("The table map has no table to check. Set Fabric tables or accept the suggestions.")
        return settings, config.load_checks(documents, settings, variables), self._not_checked()

    def __str__(self) -> str:
        self._settle()
        rows: list[Sequence[str]] = [("source table", "Fabric table", "keys", "state")]
        rows += [[one_line(cell) for cell in row] for row in self._rows()]
        widths = [min(max(len(row[column]) for row in rows), 40) for column in range(3)]
        lines = [
            "  ".join([*(cell.ljust(width) for cell, width in zip(row, widths, strict=False)), row[3]]).rstrip()
            for row in rows
        ]
        unused = self._unused()
        if unused:
            lines += ["", "Fabric tables that no source table uses:", *(f"  {one_line(name)}" for name in unused)]
        if self.notes:
            lines += ["", "Please note:", *(f"  {one_line(note)}" for note in dict.fromkeys(self.notes))]
        return "\n".join([*lines, "", self._next_step()])

    __repr__ = __str__

    def _repr_html_(self) -> str:
        self._settle()

        def table(rows: Sequence[Sequence[str]]) -> str:
            head, *body = rows
            cells = "".join(f"<th style='{_CELL}'>{escape(cell)}</th>" for cell in head)
            lines = "".join(
                "<tr>" + "".join(f"<td style='{_CELL}'>{escape(one_line(cell))}</td>" for cell in row) + "</tr>"
                for row in body
            )
            return f"<table style='border-collapse:collapse;background:transparent'><tr>{cells}</tr>{lines}</table>"

        parts = [table([("source table", "Fabric table", "keys", "state"), *self._rows()])]
        if unused := self._unused():
            parts.append(table([("Fabric tables that no source table uses",), *((name,) for name in unused)]))
        parts += [f"<p>{escape(one_line(note))}</p>" for note in dict.fromkeys(self.notes)]
        parts.append(f"<p>{escape(self._next_step())}</p>")
        return f"<div style='color:currentColor;background:transparent'>{''.join(parts)}</div>"

    def _rows(self) -> list[tuple[str, str, str, str]]:
        rows = []
        for entry in sorted(self._entries, key=lambda item: (_ORDER.index(item.state), item.name.casefold())):
            keys = entry.document.get("keys")
            listed = keys if isinstance(keys, list | tuple) else [keys]  # a wrong value is shown, and refused by run
            state = entry.state
            if state == _UNMATCHED:
                state = f"{state}: {entry.reason or _NO_TABLE}"
            elif state == _SUGGESTED and entry.reason:
                state = f"{state}: {entry.reason}"
            if entry.state != _LEFT_OUT and not keys:
                state = f"{state} (no keys: add them to see which columns of a row changed)"
            if entry.hint and "cutoff" not in entry.document:
                state = f"{state} (cut-off column? {entry.hint})"
            target = entry.suggestion if entry.state == _SUGGESTED else entry.target_text
            rows.append((entry.name, target or "-", ", ".join(map(str, listed)) if keys else "-", state))
        return rows

    def _next_step(self) -> str:
        states = {entry.state for entry in self._entries}
        steps = []
        if _UNMATCHED in states:
            steps.append("set unmatched tables with tables[name] = 'schema.table' (None leaves one out)")
        if _SUGGESTED in states:
            steps.append("confirm suggestions with tables.accept()")
        steps.append("run dqparity.run(tables), or keep the map with tables.save(path)")
        return f"Next: {'; then '.join(steps)}."

    def _settle(self) -> None:
        """A table written into an entry's dict counts as set, and is on the map's target connection."""
        for entry in self._entries:
            target = entry.document.get("target")
            if (
                self._target_connection
                and isinstance(target, dict)
                and {"table", "connection"} & set(target) == {"table"}
            ):
                entry.document["target"] = {"connection": self._target_connection, **target}
            if entry.state in (_UNMATCHED, _SUGGESTED) and entry.target_text:
                entry.state, entry.suggestion, entry.reason = _SET, None, None

    def _checked(self) -> list[_Entry]:
        return [entry for entry in self._entries if entry.state in (_MATCHED, _SET)]

    def _reason(self, entry: _Entry) -> str:
        """Why an entry that isn't checked isn't."""
        if entry.state == _LEFT_OUT:
            return _LEFT_OUT
        if entry.state == _SUGGESTED:
            why = f" ({entry.reason})" if entry.reason else ""
            return f"{_SUGGESTED} {entry.suggestion}{why}"
        return entry.reason or _NO_TABLE

    def _not_checked(self) -> list[NotChecked]:
        found = [
            NotChecked(entry.source_text, "source", self._reason(entry), entry.state == _LEFT_OUT)
            for entry in self._entries
            if entry.state not in (_MATCHED, _SET)
        ]
        return found + [NotChecked(name, "target", _UNUSED, True) for name in self._unused()]

    def _unused(self) -> list[str]:
        used = [
            _parts(name)
            for entry in self._entries
            if entry.state != _LEFT_OUT
            for name in (entry.target_text, entry.suggestion)
            if name
        ]

        def is_used(name: str) -> bool:
            parts = _parts(name)
            return any(other == parts or (len(other) == 1 and other[0] == parts[-1]) for other in used)

        return [name for name in self._targets if not is_used(name)]

    def _matching(self, name: str) -> list[_Entry]:
        """Entries called so: by name, table or schema.table, exactly if any is, else ignoring case."""

        def names(entry: _Entry) -> set[str]:
            found = {entry.name, entry.table, entry.source_text}
            if entry.schema:
                found.add(f"{entry.schema}.{entry.table}")
            return found

        exact = [entry for entry in self._entries if entry.name == name]
        exact = exact or [entry for entry in self._entries if name in names(entry)]
        if exact:
            return exact
        folded = name.casefold()
        return [entry for entry in self._entries if folded in {other.casefold() for other in names(entry)}]

    def _entry(self, name: str) -> _Entry:
        found = self._matching(name)
        if len(found) == 1:
            return found[0]
        if found:
            raise ConfigError(f"{name} could mean {', '.join(entry.name for entry in found)}. Use one of those.")
        close = difflib.get_close_matches(name, [entry.name for entry in self._entries], n=3, cutoff=0.4)
        hint = f" Did you mean {' or '.join(close)}?" if close else ""
        raise ConfigError(f"The map has no table {name}.{hint}")

    def _loaded_settings(self, variables: Mapping[str, str] | None) -> Settings:
        return config.load_settings(self._settings, variables)

    def _change(self, entry: _Entry, change: Mapping[str, Any]) -> None:
        """Merge check-file settings into an entry, refusing wrong words at once."""
        change = dict(change)
        merged = config._merge(entry.document, change)
        target = change.get("target")
        if isinstance(target, Mapping) and isinstance(target.get("table"), str):
            connection = target.get("connection", self._target_connection)
            if connection == self._target_connection:
                self._check_target(target["table"])
                if connection:
                    merged["target"] = {"connection": connection, **merged["target"]}
        trial = merged if merged.get("target") else {**merged, "target": {"table": "not_yet_set"}}
        config.load_checks([trial], self._loaded_settings(self._variables), self._variables)
        entry.document.clear()
        entry.document.update(merged)
        if entry.state == _LEFT_OUT:
            entry.state = _UNMATCHED
        if isinstance(target, Mapping) and entry.target_text:
            entry.state, entry.suggestion, entry.reason = _SET, None, None
        self._settle()

    def _add(self, name: str, change: Mapping[str, Any]) -> None:
        """A table that wasn't listed, or a query."""
        document: dict[str, Any] = {"name": name, "source": {}}
        if self._connection:
            document["source"]["connection"] = self._connection
        given = change.get("source")
        if not (isinstance(given, Mapping) and set(given) & {"table", "query", "copy", "power_query"}):
            document["source"]["table"] = _literal(name)
        document = config._merge(document, change)
        if "copy" in document["source"]:
            document["source"].pop("connection", None)  # a copy holds its own
        target = document.get("target")
        if isinstance(target, str):
            raise ConfigError(f"{name}: write target as a dict, such as {{'table': '{target}'}}.")
        if isinstance(target, Mapping) and isinstance(target.get("table"), str):
            self._check_target(target["table"])
            if self._target_connection:
                document["target"] = {"connection": self._target_connection, **target}
        config.load_checks([document], self._loaded_settings(self._variables), self._variables)
        parts = config.split_name(name)
        self._entries.append(_Entry(name, parts[-1], ".".join(parts[:-1]), document, _SET))

    def _check_target(self, written: str) -> None:
        """Refuse a table that doesn't exist in a schema that was listed. Other schemas are taken as given."""
        parts = _parts(written)
        tables = self._listed.get(parts[:-1]) if len(parts) > 1 else None
        if tables is not None and parts[-1] not in tables:
            close = difflib.get_close_matches(parts[-1], list(tables), n=3, cutoff=0.4)
            hint = f" Did you mean {' or '.join(tables[name] for name in close)}?" if close else ""
            raise ConfigError(f"There is no table {written}.{hint}")


def _parts(name: str) -> tuple[str, ...]:
    return tuple(part.casefold() for part in config.split_name(name))


def _free_name(stem: str, taken: set[str]) -> str:
    """The stem, numbered when a name like it is taken."""
    folded = {name.casefold() for name in taken}
    name, number = stem, 1
    while name.casefold() in folded:
        number += 1
        name = f"{stem}_{number}"
    return name


def _entry_names(tables: Sequence[tuple[str, str]]) -> list[str]:
    """A name for each (schema, table): the table's, with its schema when two have it, and unique ignoring case."""
    schemas: dict[str, set[str]] = {}
    for schema, table in tables:
        schemas.setdefault(table.casefold(), set()).add(schema)
    names: list[str] = []
    taken: set[str] = set()
    for schema, table in tables:
        stem = f"{schema}.{table}" if schema and len(schemas[table.casefold()]) > 1 else table
        name = _free_name(stem, taken)
        taken.add(name)
        names.append(name)
    return names


def _forms(name: str, layers: frozenset[str]) -> set[str]:
    """The ways a name could be written: without punctuation, one layer word and a plural ending."""
    spaced = re.sub(r"(?<=[a-z0-9])(?=[A-Z])", " ", name)
    words = [word.casefold() for word in re.split(r"[\W_]+", spaced) if word]
    if len(words) > 1 and words[0] in layers:
        words = words[1:]
    elif len(words) > 1 and words[-1] in layers:
        words = words[:-1]
    word = "".join(words)
    forms = {word}
    if word.endswith("ies"):
        forms.add(word[:-3] + "y")
    if word.endswith("es"):
        forms.add(word[:-2])
    if word.endswith("s") and not word.endswith("ss"):
        forms.add(word[:-1])
    return forms - {""}


def _and(items: Sequence[str]) -> str:
    return f"{', '.join(items[:-1])} and {items[-1]}" if len(items) > 1 else items[0]


def _pair(
    entries: Sequence[_Entry],
    targets: Sequence[tuple[tuple[str, ...], str]],
    target_name: str,
    layers: frozenset[str],
    target_connection: str | None,
) -> None:
    """Give each entry its Fabric table: the one of the expected name, else at most a suggestion."""
    index: dict[str, list[tuple[tuple[str, ...], str]]] = {}
    for schema, table in targets:
        index.setdefault(table.casefold(), []).append((schema, table))
    wanted = {id(entry): target_name.format(schema=entry.schema, table=entry.table) for entry in entries}
    claims: dict[str, list[_Entry]] = {}
    for entry in entries:
        claims.setdefault(wanted[id(entry)].casefold(), []).append(entry)

    def written(found: tuple[tuple[str, ...], str]) -> str:
        return _literal(_qualified((*found[0], found[1]), "`", "`"))

    used: set[tuple[tuple[str, ...], str]] = set()
    for folded, claimants in claims.items():
        found = index.get(folded, [])
        if not found:
            continue
        if len(found) > 1:
            for entry in claimants:
                entry.reason = f"found in {_and(['.'.join(schema) for schema, _ in found])}"
            continue
        if len(claimants) > 1:
            exact = [entry for entry in claimants if wanted[id(entry)] == found[0][1]]
            if len(exact) != 1:
                for entry in claimants:
                    names = [f"{item.schema}.{item.table}" if item.schema else item.table for item in claimants]
                    entry.reason = f"{_and(names)} would all be {written(found[0])}"
                continue
            claimants = exact
        entry = claimants[0]
        entry.document["target"] = {"table": written(found[0])}
        if target_connection:
            entry.document["target"] = {"connection": target_connection, **entry.document["target"]}
        entry.state = _MATCHED
        used.add(found[0])

    free = [(found, _forms(found[1], layers)) for found in targets if found not in used]
    candidates = {
        id(entry): [found for found, forms in free if forms & _forms(entry.table, layers)]
        for entry in entries
        if entry.state == _UNMATCHED and entry.reason is None
    }
    wanted_by: dict[tuple[tuple[str, ...], str], int] = {}
    for matches in candidates.values():
        for match in matches:
            wanted_by[match] = wanted_by.get(match, 0) + 1
    for entry in entries:
        matches = candidates.get(id(entry), [])
        if len(matches) == 1 and wanted_by[matches[0]] == 1:
            entry.state, entry.suggestion = _SUGGESTED, written(matches[0])


def map_tables(
    source: str | None = None,
    target: str | Sequence[str] | None = None,
    *,
    source_schema: str | Sequence[str] | None = None,
    target_connection: str | None = None,
    include: str | Sequence[str] = "*",
    exclude: str | Sequence[str] = (),
    target_name: str = "{table}",
    pipeline: str | None = None,
    workspace: str | None = None,
    settings: str | Path | Mapping[str, Any] | None = None,
    variables: Mapping[str, str] | None = None,
    spark: Any = None,
) -> TableMap:
    """List the source tables and the Fabric table of each, ready for `run`.

    `source` is a connection of the settings or the name of a Fabric connection; None means a schema in the lakehouse,
    named by `source_schema`. `target` is the schema, or schemas, of the Fabric tables. `pipeline` takes the pairs from
    a load pipeline's latest run instead.
    """
    raw = _raw_settings(settings, variables)
    if pipeline is not None:
        if source or target or source_schema or target_connection:
            raise ConfigError("pipeline= finds the tables itself. Leave out source, target and their schemas.")
        return _from_pipeline(pipeline, raw, include, exclude, workspace=workspace, variables=variables, spark=spark)
    if workspace is not None:
        raise ConfigError("workspace only goes with pipeline=.")
    if target is None:
        raise ConfigError("Give target, the schema of the Fabric tables.")
    if source is None and source_schema is None:
        raise ConfigError("Give source, a connection, or source_schema, a schema in the lakehouse.")
    connections = raw.get("connections") or {}
    if source and source not in connections:
        raw = {**raw, "connections": {**connections, source: {"fabric_connection": source}}}
    loaded = config.load_settings(raw, variables)
    target_spec = None
    if target_connection:
        target_spec = loaded.connections.get(target_connection)
        if target_spec is None:
            raise ConfigError(f"There is no connection called {target_connection} in the settings.")
    spark = platforms.get_spark(spark)
    if spark is None and (target_spec is None or source is None):
        raise DQParityError("map_tables lists tables with Spark. Run it in a notebook or pass spark=.")

    targets, listed = _list_targets(target, target_spec, loaded, spark)
    found: Found
    layers: frozenset[str] = frozenset()
    if source is None:
        schemas = _as_list(source_schema)
        found = []
        for schema in schemas:
            names = _lakehouse_tables(spark, schema)
            if not names:
                raise _none_found(schema, "source_schema")
            found += [(schema, table, [], []) for table in names]
        source_label = ", ".join(schemas)
        spec = None
    else:
        spec = sign_in(loaded.connections[source], spark)
        found, schemas = _list_source(spec, source_schema, spark)
        layers = frozenset({spec.database.casefold()} - {""})
        source_label = source

    kept = [item for item in found if _matches(item[1], include) and not _matches(item[1], exclude)]
    schema_names = [_bare_schema(spec, schema) for schema, _, _, _ in kept]
    names = _entry_names([(schema, table) for schema, (_, table, _, _) in zip(schema_names, kept, strict=True)])
    entries = []
    for name, bare, (schema, table, columns, keys) in zip(names, schema_names, kept, strict=True):
        side = _source_side(spec, schema, table)
        if source:
            side = {"connection": source, **side}
        document: dict[str, Any] = {"name": _literal(name), "source": side}
        if keys:
            document["keys"] = _literal(keys)
        entries.append(_Entry(name, table, bare, document, _UNMATCHED, hint=_cutoff_column(columns)))
    layers = _LAYERS | layers | {_bare_schema(spec, schema).casefold() for schema in schemas}
    _pair(entries, targets, target_name, layers, target_connection)
    return TableMap(
        raw,
        entries,
        variables=variables,
        connection=source,
        source_label=source_label,
        target_label=", ".join(_as_list(target)),
        target_connection=target_connection,
        listed=listed,
        targets=[_literal(_qualified((*schema, table), "`", "`")) for schema, table in targets],
    )


def _as_list(value: str | Sequence[str] | None) -> list[str]:
    if value is None:
        return []
    return [value] if isinstance(value, str) else list(value)


def _bare_schema(spec: ConnectionSpec | None, schema: str) -> str:
    """The schema's own name. A name from the catalog of a copied database is one part, whatever it holds."""
    if spec is not None and spec.driver == "copy":
        return schema
    return config.split_name(schema)[-1]


def _none_found(schema: str, setting: str) -> ConfigError:
    return ConfigError(f"{schema} holds no table, or doesn't exist. Check {setting}.")


def _raw_settings(
    settings: str | Path | Mapping[str, Any] | None, variables: Mapping[str, str] | None
) -> dict[str, Any]:
    """The settings as written, after checking that they are good."""
    if isinstance(settings, Settings):
        raise ConfigError("Give settings as a dict or a settings file: a map file has to hold them as written.")
    if settings is None:
        return {}
    config.load_settings(settings, variables)
    if isinstance(settings, Mapping):
        return dict(settings)
    documents = [document for document in config._read_yaml(platforms.local_path(settings), "settings", []) if document]
    return dict(documents[0]) if documents else {}


def _lakehouse_tables(spark: Any, schema: str) -> list[str]:
    try:
        names = spark_tables(spark, schema)
    except Exception as error:
        raise ConfigError(f"The tables of {schema} can't be listed: {describe(error)}") from None
    return [name for name in names if not name.startswith("dqparity_")]


def _list_targets(
    target: str | Sequence[str], spec: ConnectionSpec | None, settings: Settings, spark: Any
) -> tuple[list[tuple[tuple[str, ...], str]], dict[tuple[str, ...], dict[str, str]]]:
    """Every Fabric table as (schema parts, name), and per schema the names it holds."""
    found: list[tuple[tuple[str, ...], str]] = []
    listed: dict[tuple[str, ...], dict[str, str]] = {}
    client = None
    try:
        if spec is not None:
            spec = sign_in(spec, spark)
            client = open_client(spec, spark)
        for schema in _as_list(target):
            if spec is None:
                names = _lakehouse_tables(spark, schema)
            else:
                assert client is not None
                names = sorted(side_class(spec).tables(client, schema))
            if not names:
                raise _none_found(schema, "target")
            parts = config.split_name(schema)
            listed[tuple(part.casefold() for part in parts)] = {name.casefold(): name for name in names}
            found += [(parts, name) for name in names]
    finally:
        if client is not None:
            client.close()
    return found, listed


Found = list[tuple[str, str, list[Any], list[str]]]  # schema, table, columns, key


def _list_source(
    spec: ConnectionSpec, source_schema: str | Sequence[str] | None, spark: Any
) -> tuple[Found, list[str]]:
    """Every table of the source's schemas with its columns and primary key."""
    found: Found = []
    if spec.driver == "copy":
        if not source_schema and spec.fabric_type == "GoogleBigQuery":
            raise ConfigError(
                f"{spec.name}: BigQuery lists the datasets of its US region only. "
                "Say which dataset with source_schema=."
            )
        schemas = _as_list(source_schema) or [_only(spec, catalogs.schemas(spec, spark))]
        for schema in schemas:
            tables = catalogs.tables(spec, schema, spark)
            if not tables:
                raise _none_found(schema, "source_schema, which is written as the database spells it")
            found += [(schema, table, [], tables[table]) for table in sorted(tables, key=str.casefold)]
        return found, schemas
    side = side_class(spec)
    opening, closing_mark = _QUOTES.get(spec.type or "", ("[", "]"))
    with closing(open_client(spec, spark)) as client:
        schemas = _as_list(source_schema)
        if not schemas:
            own = spec.database if spec.type == "mysql" else ""
            name = own or _only(spec, side.schemas(client))
            schemas = [_qualified((name,), opening, closing_mark)]
        for schema in schemas:
            columns, keys = side.tables(client, schema), side.primary_keys(client, schema)
            if not columns:
                raise _none_found(schema, "source_schema")
            for table in sorted(columns, key=str.casefold):
                found.append((schema, table, columns[table], keys.get(table, [])))
    return found, schemas


def _only(spec: ConnectionSpec, schemas: Sequence[str]) -> str:
    if len(schemas) == 1:
        return schemas[0]
    if not schemas:
        raise ConfigError(f"{spec.name}: no schema with tables was found. Check the database and give source_schema.")
    raise ConfigError(f"{spec.name} has these schemas: {', '.join(schemas)}. Say which with source_schema=.")


# The case in which these databases read a name without quotes. A name in another case has to be quoted.
_FOLDS_UP = ("Oracle", "AmazonRdsForOracle", "Snowflake", "Db2", "SapHana")
_FOLDS_DOWN = ("AmazonRedshift",)


def _source_side(spec: ConnectionSpec | None, schema: str, table: str) -> dict[str, str]:
    """The source as a check file writes it: a table, or a query when a copied table's name has to be quoted."""
    if spec is not None and spec.driver == "copy":
        fold = str.upper if spec.fabric_type in _FOLDS_UP else str.lower if spec.fabric_type in _FOLDS_DOWN else None
        parts = (schema, table)
        if fold and any(part != fold(part) for part in parts):
            quoted = ".".join('"' + part.replace('"', '""') + '"' for part in parts)
            return {"query": _literal(f"SELECT * FROM {quoted}")}
    return {"table": _literal(_source_name(spec, schema, table))}


def _source_name(spec: ConnectionSpec | None, schema: str, table: str) -> str:
    """The source table as a check file writes it."""
    opening, closing_mark = _QUOTES.get((spec.type or "") if spec else "", ("`", "`") if spec is None else ("[", "]"))
    if spec is not None and spec.driver == "copy":
        opening, closing_mark = ("`", "`") if spec.fabric_type == "GoogleBigQuery" else ('"', '"')
    parts = [schema] if spec is not None and spec.driver == "copy" else list(config.split_name(schema))
    if spec is not None and spec.type == "mysql" and parts == [spec.database]:
        parts = []
    return _qualified((*parts, table), opening, closing_mark)


def _from_pipeline(
    pipeline: str,
    raw: dict[str, Any],
    include: str | Sequence[str],
    exclude: str | Sequence[str],
    *,
    workspace: str | None,
    variables: Mapping[str, str] | None,
    spark: Any,
) -> TableMap:
    """The pairs that a load pipeline's latest run copied, read from the check files it would draft."""
    with tempfile.TemporaryDirectory(prefix="dqparity_map_") as folder:
        report = draft_from_pipeline(pipeline, folder, raw, workspace=workspace, variables=variables, spark=spark)
        documents = [yaml.safe_load(path.read_text(encoding="utf-8")) for path in report.written]
    if report.settings_lines:
        added = yaml.safe_load("connections:\n" + report.settings_lines)["connections"]
        raw = {**raw, "connections": {**(raw.get("connections") or {}), **added}}

    entries: list[_Entry] = []
    for document in documents:
        name = document["name"]
        source = document["source"].get("table")
        parts = config.split_name(source) if source else (name,)
        if not _matches(parts[-1], include) or _matches(parts[-1], exclude):
            continue
        schema = parts[-2] if len(parts) > 1 else ""
        entries.append(_Entry(name, parts[-1], schema, document, _MATCHED))
    for document in report.appending:
        name = document["name"]
        target = document.pop("target")["table"]
        if _matches(name, include) and not _matches(name, exclude):
            entries.append(_Entry(name, name, "", document, _SUGGESTED, reason=APPENDS, suggestion=target))
    for text in report.skipped:
        what, _, why = text.partition(": ")
        if why == f"{APPENDS}.":  # it is among the suggestions
            continue
        name = _free_name(what, {entry.name for entry in entries})
        entries.append(_Entry(name, what, "", {"name": name}, _UNMATCHED, reason=why or None))
    notes = [*report.notes, *(f"Fewer rows were written than read: {text}" for text in report.fewer_rows)]
    connections = list(raw.get("connections") or {})
    return TableMap(
        raw,
        entries,
        variables=variables,
        connection=connections[0] if len(connections) == 1 else None,
        source_label=f"pipeline {pipeline}",
        target_label="lakehouse",
        notes=notes,
    )


def load_map(path: str | Path, *, variables: Mapping[str, str] | None = None) -> TableMap:
    """Read a map file that `TableMap.save` wrote, or one written by hand."""
    found = as_map(path, variables)
    if found is None:
        raise ConfigError(f"{Path(path).name} isn't a table map: a map file is one YAML document that has tables.")
    return found


def as_map(checks: Any, variables: Mapping[str, str] | None = None) -> TableMap | None:
    """The table map that `checks` is or names, or None when it is something else."""
    if isinstance(checks, TableMap):
        return checks
    if not isinstance(checks, str | Path):
        return None
    path = platforms.local_path(checks)
    if path.suffix.lower() not in (".yml", ".yaml") or not path.is_file():
        return None
    problems: list[str] = []
    documents = [document for document in config._read_yaml(path, path.name, problems) if document is not None]
    if problems or len(documents) != 1 or not isinstance(documents[0], Mapping) or "tables" not in documents[0]:
        return None  # read again as check files, which reports what is wrong
    return _from_data(documents[0], path.name, variables)


def _from_data(data: Mapping[str, Any], origin: str, variables: Mapping[str, str] | None) -> TableMap:
    unknown = [str(key) for key in data if key not in _MAP_KEYS]
    settings = data.get("settings") or {}
    tables = data.get("tables") or []
    rest = data.get("not_checked") or []
    if (
        unknown
        or not isinstance(settings, Mapping)
        or not isinstance(tables, list)
        or not isinstance(rest, list)
        or not all(isinstance(item, Mapping) for item in (*tables, *rest))
        or not all(isinstance(item.get("source", item.get("target")), str) for item in rest)
    ):
        raise ConfigError(f"{origin}: a table map holds {', '.join(_MAP_KEYS)}, as `TableMap.save` writes them.")

    connection, target_connection = data.get("source_connection"), data.get("target_connection")

    items: list[tuple[str, str, dict[str, Any], str, str | None, str | None]] = []
    for item in tables:
        document = dict(item)
        source = document.get("source")
        written = source.get("table") if isinstance(source, Mapping) else None
        parts = config.split_name(written) if isinstance(written, str) else (str(document.get("name")),)
        schema = parts[-2] if len(parts) > 1 else ""
        items.append((schema, parts[-1], document, _SET, None, None))
    targets = []
    for item in rest:
        if "target" in item:
            targets.append(item["target"])
            continue
        written, reason = item["source"], str(item.get("reason") or _NO_TABLE)
        try:
            parts = config.split_name(written)
        except ConfigError:
            parts = (written,)
        side = {"connection": connection} if connection else {}
        kept = item.get("check")
        document = dict(kept) if isinstance(kept, Mapping) else {"name": written, "source": {**side, "table": written}}
        state = _UNMATCHED
        why: str | None = _NO_TABLE_THEN if reason == _NO_TABLE else reason
        suggestion = item.get("suggestion")
        if suggestion:
            state, suggestion = _SUGGESTED, str(suggestion)
            why = None if reason == _SUGGESTED else reason
        elif reason == _LEFT_OUT:
            state, why = _LEFT_OUT, None
        items.append((parts[-2] if len(parts) > 1 else "", parts[-1], document, state, why, suggestion))

    names = _entry_names([(schema, table) for schema, table, *_ in items])
    entries: list[_Entry] = []
    for name, (schema, table, document, state, why, suggestion) in zip(names, items, strict=True):
        if isinstance(document.get("name"), str):
            name = document["name"].replace("$${", "${")
        name = _free_name(name, {entry.name for entry in entries})
        entries.append(_Entry(name, table, schema, document, state, why, suggestion))
    targets += [entry.target_text for entry in entries if entry.target_text]
    targets += [entry.suggestion for entry in entries if entry.suggestion]
    return TableMap(
        settings,
        entries,
        variables=variables,
        connection=connection,
        source_label=connection or "lakehouse",
        target_label="Fabric",
        target_connection=target_connection,
        targets=list(dict.fromkeys(targets)),
    )
