"""Transformations: the rows a table should hold, worked out from its input and compared with what it does hold."""

from __future__ import annotations

import re
from collections import Counter
from collections.abc import Iterator, Mapping, MutableMapping, Sequence
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any

import yaml

from . import platforms
from .checks import counted, listed
from .connections.spark_table import SparkSide
from .errors import ConfigError
from .model import CheckResult, Column, Family, Field, JoinSpec, Pairing, Relation, Side, Status, TableSpec
from .rows import Cause, Kind, RowsOutcome, Texts
from .rulebook import only_rules

# Columns added to the input while its rows are sorted into kept and removed.
_FIRST, _ORDER, _RANK, _STEP = "dqparity_first", "dqparity_order", "dqparity_rank", "dqparity_step"
_PART, _BEFORE, _MATCH, _GROUP = "dqparity_part", "dqparity_before", "dqparity_match_", "dqparity_group_"
_KEPT = 0
_MOST_VARIANTS = 12


def expect(
    source: str | None = None,
    *,
    query: str | None = None,
    union: Sequence[str] | Mapping[str, str | Mapping[str, Any]] | None = None,
    join: Mapping[str, Mapping[str, Any]] | None = None,
    columns: Mapping[str, str] | None = None,
    where: str | Sequence[str] | Mapping[str, str] | None = None,
    keys: Sequence[str] | str | None = None,
    keep_latest: str | Sequence[str] | None = None,
    where_latest: str | Sequence[str] | Mapping[str, str] | None = None,
    distinct: bool = False,
    group_by: str | Sequence[str] | Mapping[str, str] | None = None,
    totals: Mapping[str, str] | None = None,
    history: Mapping[str, Any] | None = None,
    tolerance: str | float | None = None,
    ignore: Sequence[str] | str | None = None,
    rules: Mapping[str, Any] | None = None,
    **options: Any,
) -> dict[str, Any]:
    """What a transformed table should hold, as the words of a check file.

    `source` is the table it is made from, or `query` a query over such tables. `where` says which rows stay.
    `keep_latest` keeps one row for each of the `keys`: the one with the highest value in this column. `where_latest`
    says which of those stay. `columns` holds a Spark SQL expression for each column that was changed; the others are
    expected as they are. `distinct` removes repeated rows. `ignore` names columns that aren't compared. `options` are
    other settings of a check file, such as `checks` or `show_values`.

    `union` replaces `source` for a table made from several: their names, or a name for each source and its table. In
    place of a table's name can stand {"table": ..., "columns": {...}, "where": ...}, for a source whose columns have
    other names. `join` adds the columns of other tables under a short name: {"c": {"table": "silver.customers",
    "on": "customer_id = c.customer_id"}} makes c.full_name usable in every expression. It keeps rows without a match,
    unless "how" is "inner". A summed table has `group_by`, its groups, and `totals`, an expression for each total.
    `tolerance` is how far a number may be off, such as 0.01 or "0.1%".

    `history` is for a table that keeps old versions (SCD type 2): {"from": "valid_from", "to": "valid_to", "current":
    "is_current"}. The current rows are compared with the input, and the periods of all versions are checked. "end" is
    the date that stands for no end, when it isn't empty or in the year 9999. "step" is how long after an end the next
    version starts, such as "1d", and "gaps" is "warn" or "ignore" when a key may be away for a while.

    `rules`, made with `dqparity.rules`, are checked on the table as well.
    """

    def many(value: Any) -> Any:
        return [value] if isinstance(value, str) else value

    expected = {
        "union": union if union is None or isinstance(union, Mapping) else list(many(union)),
        "join": join,
        "where": where,
        "keep_latest": many(keep_latest),
        "where_latest": where_latest,
        "distinct": distinct or None,
        "columns": None if columns is None else dict(columns),
        "group_by": many(group_by),
        "totals": totals,
        "history": history,
        "tolerance": tolerance,
    }
    made_from = {"table": source, "query": query}
    document: dict[str, Any] = {
        "source": {name: value for name, value in made_from.items() if value is not None} or None,
        "keys": None if keys is None else list(many(keys)),
        "expect": {name: _plain(value) for name, value in expected.items() if value is not None},
        "columns": None if ignore is None else {"ignore": list(many(ignore))},
        "rules": None if rules is None else only_rules(rules),
        **options,
    }
    return {name: value for name, value in document.items() if value is not None}


def _plain(value: Any) -> Any:
    """Lists and dicts of the basic kinds, which YAML can write."""
    if isinstance(value, Mapping):
        return {name: _plain(item) for name, item in value.items()}
    return [_plain(item) for item in value] if isinstance(value, list | tuple) else value


class Transformations(MutableMapping[str, dict[str, Any]]):
    """The transformed tables of a run: each table's name, and what it should hold."""

    def __init__(self, tables: Mapping[str, Mapping[str, Any]] | None = None) -> None:
        self._documents: dict[str, dict[str, Any]] = {}
        for name, expected in (tables or {}).items():
            self[name] = expected  # type: ignore[assignment]

    def __setitem__(self, name: str, expected: Mapping[str, Any]) -> None:
        made = expected.get("expect") if isinstance(expected, Mapping) else None
        united = isinstance(made, Mapping) and made.get("union")
        if not isinstance(expected, Mapping) or not ("source" in expected or united or "rules" in expected):
            raise ConfigError(
                f'{name}: say what the table should hold with dqparity.expect("bronze.table", ...), or give it '
                "dqparity.rules(...)."
            )
        document = {"name": name, "target": {"table": name}, **expected}
        if "source" in expected or united:
            document.setdefault("expect", {})
        self._documents[name] = document

    def __getitem__(self, name: str) -> dict[str, Any]:
        return self._documents[name]

    def __delitem__(self, name: str) -> None:
        del self._documents[name]

    def __iter__(self) -> Iterator[str]:
        return iter(self._documents)

    def __len__(self) -> int:
        return len(self._documents)

    def __repr__(self) -> str:
        lines = []
        for name, document in self._documents.items():
            lines.append(f"{_made_from(document)} -> {name}" if "expect" in document else f"rules -> {name}")
        return "\n".join(lines) or "no transformations"

    def documents(self) -> list[dict[str, Any]]:
        """The checks, as `run` reads them."""
        return list(self._documents.values())

    def save(self, path: str | Path) -> None:
        """Write a check file, which `run` reads back."""
        text = yaml.safe_dump_all(self.documents(), sort_keys=False, allow_unicode=True, width=120)
        found = platforms.local_path(path)
        found.parent.mkdir(parents=True, exist_ok=True)
        found.write_text(text, encoding="utf-8", newline="\n")


def _made_from(document: Mapping[str, Any]) -> str:
    """The input of a check, in a few words."""

    def named(part: Any) -> str:
        return str(part.get("table", "query")) if isinstance(part, Mapping) else str(part)

    rules = document.get("expect") or {}
    union = rules.get("union")
    parts = [document["source"]] if not union else list(union.values() if isinstance(union, Mapping) else union)
    joined = [named(part) for part in (rules.get("join") or {}).values()]
    return " + ".join(map(named, parts)) + (f", joined with {', '.join(joined)}" if joined else "")


def transformations(tables: Mapping[str, Mapping[str, Any]] | None = None) -> Transformations:
    """An empty list of transformed tables, or one that starts with `tables`."""
    return Transformations(tables)


@dataclass(frozen=True)
class Accounting:
    """Where the rows of the input went."""

    rows: int  # in the input
    removed: tuple[tuple[str, int], ...]  # each rule, and how many rows it removed
    parts: tuple[tuple[str, int, int], ...] = ()  # each source of a union: its rows, and those that were kept
    added: tuple[tuple[str, int], ...] = ()  # each join that found several rows, and how many rows that added
    unmatched: tuple[tuple[str, int], ...] = ()  # each left join, and the kept rows it found nothing for
    grouped: bool = False
    groups: int | None = None  # what the kept rows were summed into

    @property
    def kept(self) -> int:
        return self.rows + sum(count for _, count in self.added) - sum(count for _, count in self.removed)

    def text(self) -> str:
        rows = f"{self.rows:,} in the input"
        if self.parts:
            rows += f" ({', '.join(f'{count:,} from {name}' for name, count, _ in self.parts)})"
        parts = [rows]
        parts += [f"{count:,} added by {join}" for join, count in self.added]
        parts += [f"{count:,} removed by {rule}" for rule, count in self.removed if count]
        if self.grouped:
            parts.append(f"summed into {counted(self.groups or 0, 'group')}")
        found = [f"{count:,} without a match in {name}" for name, count in self.unmatched if count]
        return ", ".join(parts) + (f". {self.kept:,} kept, of them {' and '.join(found)}" if found else "")


class ExpectedSide(SparkSide):
    """The rows that a transformed table should hold, as a query over its input.

    The input is one table, or several put together, with the columns of joined tables beside them. Every row of it is
    numbered with the first rule that removes it, or with 0.
    """

    def __init__(self, given: Sequence[SparkSide], joined: Sequence[SparkSide], target: Side, spec: TableSpec) -> None:
        assert spec.expect is not None
        self._spec = spec
        self._expect = spec.expect
        self._names = [part.name for part in spec.expect.union]
        self._joined = list(zip(spec.expect.joins, joined, strict=True))
        label = " + ".join(side.label for side in given)
        self._base = self._base_sql(given)
        base = given[0] if len(given) == 1 else SparkSide(given[0]._spark, Relation(query=self._base), label)
        own = (_PART.casefold(), _BEFORE.casefold())
        self._input = [column for column in base.columns() if column.name.casefold() not in own]
        self._beside = {join.name: side.columns() for join, side in self._joined}
        for name in self._beside:
            if name.casefold() in {column.name.casefold() for column in self._input}:
                raise ConfigError(f"{spec.name}: join.{name} has the name of a column of {label}. Give it another one.")
        self._grouped = bool(self._expect.totals)
        self._periods: frozenset[str] = frozenset()
        self._label = label
        self._chosen = self._choose(target.columns())
        super().__init__(given[0]._spark, Relation(query=self._result_sql()), label)
        self.version = given[0].version if len(given) == 1 else None  # the input was pinned

    # The input

    def _read(self, side: SparkSide) -> str:
        return self.dialect._source(side.relation) + self.dialect._where(side.relation)

    def _base_sql(self, given: Sequence[SparkSide]) -> str:
        """The one table, or the rows of all of them with the number of the source each came from."""
        if not self._expect.union:
            return f"SELECT * FROM {self._read(given[0])}"
        quote = self.dialect.quote
        tables = []
        for part, side in zip(self._expect.union, given, strict=True):
            own = {column.name.casefold(): (column.name, quote(column.name)) for column in side.columns()}
            own.update((name.casefold(), (name, f"({sql}\n)")) for name, sql in part.columns.items())
            tables.append(own)
        names = {key: name for own in reversed(tables) for key, (name, _) in own.items()}
        ordered = list(dict.fromkeys(key for own in tables for key in own))
        selects, number = [], 1
        for index, (part, side, own) in enumerate(zip(self._expect.union, given, tables, strict=True)):
            columns = "".join(f"{own[key][1] if key in own else 'NULL'} AS {quote(names[key])}, " for key in ordered)
            before = self._first_broken(part.where, number, str(_KEPT))
            number += len(part.where)
            selects.append(f"SELECT {columns}{index} AS {_PART}, {before} AS {_BEFORE} FROM {self._read(side)}")
        return "\nUNION ALL\n".join(selects)

    def _joined_sql(self, joins: int | None = None) -> str:
        """The input with a struct of the matching row of each joined table, under the join's name.

        A struct, so that a column's bare name always means the input's own.
        """
        sql = self._base
        for number, (join, side) in enumerate(self._joined[:joins]):
            name, match = self.dialect.quote(join.name), f"{_MATCH}{number}"
            where = "".join(f"(({condition}\n)) AND " for _, condition in join.where) + "true"
            rows = f"SELECT * FROM {self._read(side)}"
            right = f"SELECT struct(*) AS {name}, true AS {match} FROM ({rows}) AS dqparity_c WHERE {where}"
            sql = (
                f"SELECT dqparity_a.*, dqparity_b.{name}, dqparity_b.{match} FROM ({sql}) AS dqparity_a "
                f"LEFT JOIN ({right}) AS dqparity_b ON ({join.on}\n)"
            )
        return sql

    # What the table should hold

    def _choose(self, target: Sequence[Column]) -> dict[str, str]:
        """An expression for every expected column: those given, and the input's own that the table also has."""
        ignored = {name.casefold() for name in self._spec.ignore}
        if self._grouped:
            groups = {name: f"{_GROUP}{index}" for index, name in enumerate(self._expect.group_by)}
            sums = {name: f"({sql}\n)" for name, sql in self._expect.totals.items()}
            return {name: sql for name, sql in {**groups, **sums}.items() if name.casefold() not in ignored}
        given = dict(self._expect.columns)
        taken = ignored | {name.casefold() for name in given}
        there = {column.name.casefold() for column in target}
        chosen = {
            column.name: self.dialect.quote(column.name)
            for column in self._input
            if column.name.casefold() in there and column.name.casefold() not in taken
        }
        chosen.update(
            (name, f"({expression}\n)") for name, expression in given.items() if name.casefold() not in ignored
        )
        if not chosen:
            raise ConfigError(
                f"{self._spec.name}: none of the columns of {self._label} is in the table, and expect.columns "
                "is empty. Say which column holds what."
            )
        return chosen

    @property
    def calculated(self) -> frozenset[str]:
        """The columns that an expression gives. Its type is Spark's choice, so it can be wider than needed."""
        return frozenset(name.casefold() for name in (*self._expect.columns, *self._expect.totals))

    def without(self, names: frozenset[str]) -> None:
        """Columns that another check looks at, so that they aren't reported as unknown."""
        self._periods = names

    @property
    def compared(self) -> list[str]:
        """The names of the expected columns."""
        return list(self._chosen)

    def gaps(self, pairing: Pairing) -> list[tuple[str, str]]:
        """Columns that nothing is known about, on both sides: they can't be checked, so they are named."""
        place = "expect.totals or group_by" if self._grouped else "expect.columns"
        unknown = []
        for column in pairing.extra:
            where = next((name for name, columns in self._beside.items() if _has(columns, column.name)), None)
            hint = f". {where} has it: add {column.name}: {where}.{column.name}" if where and not self._grouped else ""
            if column.name.casefold() in self._periods:
                continue  # the history check looks at them
            unknown.append((column.name, f"not in the input, and {place} doesn't say what it holds{hint}"))
        if self._grouped:
            return unknown
        expect = self._expect
        used = {name.casefold() for name in (*self._chosen, *self._spec.ignore)}
        rules = [condition for _, condition in (*expect.where, *expect.where_latest)]
        for part in expect.union:
            rules += [*part.columns.values(), *(condition for _, condition in part.where)]
        rules += [join.on for join in expect.joins]
        written = " ".join([*expect.columns.values(), *rules, *expect.keep_latest]).casefold()
        unused = [
            (column.name, "only in the input")
            for column in self._input
            if column.name.casefold() not in used
            and not re.search(rf"(?<!\w){re.escape(column.name.casefold())}(?!\w)", written)
        ]
        return unknown + unused

    # SQL. Every condition and expression ends with a line break, so that a comment in it ends there too.

    def _key(self, name: str) -> str:
        found = next((sql for column, sql in self._chosen.items() if column.casefold() == name.casefold()), None)
        if found is None:
            raise ConfigError(
                f"keys names {name}, but it isn't a column of both {self._label} and {self._spec.name}, and "
                "expect.columns doesn't say what it holds."
            )
        return found

    def _inner(self) -> list[tuple[int, JoinSpec]]:
        return [(index, join) for index, (join, _) in enumerate(self._joined) if join.how == "inner"]

    def _rules(self) -> list[str]:
        """What removes rows, in order. A row carries the number of the first rule that removed it."""
        rules = [f'the filter "{name}" on {part.name}' for part in self._expect.union for name, _ in part.where]
        rules += [f"the inner join with {join.relation.what}, which has no match" for _, join in self._inner()]
        rules += [f'the filter "{name}"' for name, _ in self._expect.where]
        if self._expect.keep_latest:
            rules.append(f"keeping only the newest row by {', '.join(self._expect.keep_latest)}")
        return rules + [f'the filter "{name}" on the newest rows' for name, _ in self._expect.where_latest]

    @staticmethod
    def _first_broken(conditions: Sequence[tuple[str, str]], start: int, otherwise: str, earlier: str = "") -> str:
        """The number of the first condition a row doesn't meet. One that gives NULL isn't met, as in a WHERE."""
        cases = earlier + "".join(
            f" WHEN NOT coalesce(({condition}\n), false) THEN {number}"
            for number, (_, condition) in enumerate(conditions, start)
        )
        return f"CASE{cases} ELSE {otherwise} END" if cases else otherwise

    def _sorted_sql(self) -> str:
        """The input with the number of the rule that removed each row, or 0."""
        earlier = f" WHEN {_BEFORE} <> 0 THEN {_BEFORE}" if self._expect.union else ""
        number = sum(len(part.where) for part in self._expect.union) + 1
        for index, _ in self._inner():
            earlier += f" WHEN {_MATCH}{index} IS NULL THEN {number}"
            number += 1
        first = self._first_broken(self._expect.where, number, str(_KEPT), earlier)
        rows = f"SELECT *, {first} AS {_FIRST} FROM ({self._joined_sql()}) AS dqparity_i"
        number += len(self._expect.where)
        step = _FIRST
        if self._expect.keep_latest:
            newest = ", ".join(f"({column}\n) DESC NULLS LAST" for column in self._expect.keep_latest)
            keys = ", ".join([_FIRST, *(self._key(name) for name in self._spec.keys)])
            # Rows that are equally new are put in an order of their own, so that every query picks the same one.
            plain = [self.dialect.quote(c.name) for c in self._input if c.type.family is not Family.OTHER]
            plain += [f"to_json({self.dialect.quote(name)})" for name in self._beside]
            tie = f", xxhash64({', '.join(plain)})" if plain else ""
            window = f"PARTITION BY {keys} ORDER BY {newest}"
            rows = (
                f"SELECT *, row_number() OVER ({window}{tie}) AS {_ORDER}, rank() OVER ({window}) AS {_RANK} "
                f"FROM ({rows}) AS a"
            )
            step = f"CASE WHEN {_FIRST} <> 0 THEN {_FIRST} WHEN {_ORDER} > 1 THEN {number} ELSE 0 END"
            number += 1
        if self._expect.where_latest:
            last = self._first_broken(self._expect.where_latest, number, str(_KEPT))
            step = f"CASE WHEN {step} <> 0 THEN {step} ELSE {last} END"
        return f"SELECT *, {step} AS {_STEP} FROM ({rows}) AS b"

    def _columns_sql(self) -> str:
        return ", ".join(f"{sql} AS {self.dialect.quote(name)}" for name, sql in self._chosen.items())

    def _summed_sql(self, condition: str, more: str = "") -> str:
        """The totals of the rows that meet the condition. The groups are columns first, so a number stays a value."""
        groups = [f"{_GROUP}{index}" for index in range(len(self._expect.group_by))]
        given = zip(self._expect.group_by.values(), groups, strict=True)
        columns = ", ".join(f"({sql}\n) AS {name}" for sql, name in given)
        rows = f"SELECT *, {columns} FROM ({self._sorted_sql()}) AS c WHERE {condition}"
        return f"SELECT {self._columns_sql()}{more} FROM ({rows}) AS d GROUP BY {', '.join(groups)}"

    def _result_sql(self) -> str:
        if self._grouped:
            return self._summed_sql(f"{_STEP} = {_KEPT}")
        distinct = "DISTINCT " if self._expect.distinct else ""
        return f"SELECT {distinct}{self._columns_sql()} FROM ({self._sorted_sql()}) AS c WHERE {_STEP} = {_KEPT}"

    # What became of the rows

    def _count(self, query: str) -> int:
        return int(self.rows(f"SELECT COUNT(*) FROM ({query}) AS e")[0][0])

    def account(self) -> Accounting:
        """How many rows the input has, how many each join added, and how many each rule removed."""
        groups = [_STEP, *([_PART] if self._names else [])]
        left = [(index, join) for index, (join, _) in enumerate(self._joined) if join.how == "left"]
        alone = "".join(f", SUM(CASE WHEN {_MATCH}{index} IS NULL THEN 1 ELSE 0 END)" for index, _ in left)
        by = ", ".join(groups)
        found = self.rows(f"SELECT {by}, COUNT(*){alone} FROM ({self._sorted_sql()}) AS c GROUP BY {by}")
        rows: Counter[int] = Counter()
        parts: Counter[tuple[int, bool]] = Counter()
        unmatched = [0] * len(left)
        for step, *rest in found:
            part = int(rest.pop(0)) if self._names else 0
            rows[int(step)] += int(rest[0])
            parts[part, int(step) == _KEPT] += int(rest[0])
            if int(step) == _KEPT:
                unmatched = [total + int(number) for total, number in zip(unmatched, rest[1:], strict=True)]
        removed = [(rule, rows[number]) for number, rule in enumerate(self._rules(), 1)]
        if self._expect.distinct:
            removed.append(("leaving out repeated rows", rows[_KEPT] - self._count(self.relation.query or "")))
        given, added = rows.total(), []
        if self._joined:
            given = before = self._count(self._base)
            if given != rows.total():
                for number, (join, _) in enumerate(self._joined, 1):
                    after = self._count(self._joined_sql(number))
                    if after != before:
                        added.append((f"the join with {join.relation.what}", after - before))
                    before = after
        return Accounting(
            given,
            tuple(removed),
            tuple((name, parts[i, True] + parts[i, False], parts[i, True]) for i, name in enumerate(self._names)),
            tuple(added),
            tuple((join.relation.what, count) for (_, join), count in zip(left, unmatched, strict=True)),
            self._grouped,
        )

    # Why a row differs

    def causes(self, keys: Sequence[Field], fields: Sequence[Field], key_hashes: Sequence[str]) -> Cause:
        """What can be said about the rows under these keys that differ."""
        if self._grouped:
            return self._causes_of_totals(keys, fields, key_hashes)
        gone = self._removed(keys, fields, key_hashes)
        came = self._origins(keys, fields, key_hashes)

        def cause(kind: Kind, key_hash: str, expected: list[Texts], there: list[Texts]) -> str | None:
            if kind == "missing_in_target":
                return came.get(key_hash) or ("the key has no current row" if self._expect.history else None)
            dropped = gone.get(key_hash, [])
            too_many = Counter(there) - Counter(expected)
            rule = next((rule for texts, rule in dropped if texts in too_many), None)
            if rule is None and kind == "extra_in_target":
                if not dropped and self._expect.history and not expected:
                    return "its key isn't in the input any more, so its last version should have been closed"
                if not dropped:
                    return "no row of the input gives this one"
                rule = dropped[0][1]
            if rule:
                return f"should have been removed by {rule}"
            if kind != "duplicate_in_target":
                return None
            return came.get(key_hash) or ("probably came out of a join several times" if self._joined else None)

        return cause

    def _numbered(self, query: str, keys: Sequence[Field], fields: Sequence[Field], key_hashes: Sequence[str]) -> Any:
        """(key hash, texts of the fields, number) of the query's rows under these keys. It gives the number last."""
        # The number is read as one more field. The key hash must not change, so the keys are always given.
        column = Column(_STEP, self.dialect.parse_type("int"))
        number = Field(column, replace(fields[0].how, family=Family.TEXT, trim=False, time_zone=None))
        sql = self.dialect.values_query(Relation(query=query), keys or fields, [*fields, number], key_hashes)
        for key_hash, *texts, found in self.rows(sql):
            yield key_hash.lower(), tuple(texts), int(found)

    def _removed(
        self, keys: Sequence[Field], fields: Sequence[Field], key_hashes: Sequence[str]
    ) -> dict[str, list[tuple[Texts, str]]]:
        """The rows under these keys that a rule removed: the texts of each, and the rule."""
        rules = self._rules()
        if not rules:
            return {}
        query = f"SELECT {self._columns_sql()}, {_STEP} FROM ({self._sorted_sql()}) AS c WHERE {_STEP} <> {_KEPT}"
        found: dict[str, list[tuple[Texts, str]]] = {}
        for key_hash, texts, rule in self._numbered(query, keys, fields, key_hashes):
            found.setdefault(key_hash, []).append((texts, rules[rule - 1]))
        return found

    def _origins(self, keys: Sequence[Field], fields: Sequence[Field], key_hashes: Sequence[str]) -> dict[str, str]:
        """Of the kept rows under these keys: the join that found nothing for them, or else their source."""
        said = [f"came from {name}" for name in self._names]
        case = ""
        for index, (join, _) in enumerate(self._joined):
            if join.how == "left":
                case += f" WHEN {_MATCH}{index} IS NULL THEN {len(said)}"
                said.append(f"found no match in {join.relation.what}, and an inner join drops such rows")
        if not said:
            return {}
        number = f"CASE{case} ELSE {_PART if self._names else -1} END" if case else _PART
        query = (
            f"SELECT {self._columns_sql()}, {number} AS {_STEP} FROM ({self._sorted_sql()}) AS c "
            f"WHERE {_STEP} = {_KEPT}"
        )
        found: dict[str, set[int]] = {}
        for key_hash, _, origin in self._numbered(query, keys, fields, key_hashes):
            found.setdefault(key_hash, set()).add(origin)
        single = {key_hash: next(iter(origins)) for key_hash, origins in found.items() if len(origins) == 1}
        return {key_hash: said[origin] for key_hash, origin in single.items() if origin >= 0}

    def _causes_of_totals(self, keys: Sequence[Field], fields: Sequence[Field], key_hashes: Sequence[str]) -> Cause:
        """Sums the groups again with one mistake at a time, to see which one gives the table's totals."""
        kept = f"{_STEP} = {_KEPT}"
        rules = self._rules()
        mistakes = [
            (f"{_STEP} IN ({_KEPT}, {number})", f"includes the rows that should be removed by {rule}")
            for number, rule in enumerate(rules, 1)
        ]
        if len(rules) > 1:
            mistakes.append(("true", "includes all rows that should be removed"))
        mistakes += [
            (f"{kept} AND {_MATCH}{index} IS NOT NULL", f"leaves out the rows without a match in {join.relation.what}")
            for index, (join, _) in enumerate(self._joined)
            if join.how == "left"
        ]
        if len(self._names) > 1:
            mistakes += [
                (f"{kept} AND {_PART} <> {index}", f"leaves out the rows of {name}")
                for index, name in enumerate(self._names)
            ]
        del mistakes[_MOST_VARIANTS:]
        found: dict[tuple[int, str], list[Texts]] = {}
        if mistakes:
            query = "\nUNION ALL\n".join(
                self._summed_sql(condition, f", {number} AS {_STEP}") for number, (condition, _) in enumerate(mistakes)
            )
            for key_hash, texts, number in self._numbered(query, keys, fields, key_hashes):
                found.setdefault((number, key_hash), []).append(texts)

        def cause(kind: Kind, key_hash: str, expected: list[Texts], there: list[Texts]) -> str | None:
            for number, (_, said) in enumerate(mistakes):
                if found.get((number, key_hash), []) == there:
                    return said
            return "no row of the input is in this group" if kind == "extra_in_target" else None

        return cause

    def ties(self) -> int:
        """How many keys have several newest rows that would give different results."""
        if not self._expect.keep_latest:
            return 0
        keys = ", ".join(self._key(name) for name in self._spec.keys)
        texts = f"to_json(struct({self._columns_sql()}))"
        newest = f"SELECT * FROM ({self._sorted_sql()}) AS c WHERE {_FIRST} = 0 AND {_RANK} = 1"
        return self._count(f"SELECT 1 FROM ({newest}) AS d GROUP BY {keys} HAVING COUNT(DISTINCT {texts}) > 1")


def _has(columns: Sequence[Column], name: str) -> bool:
    return any(column.name.casefold() == name.casefold() for column in columns)


def explain_joins(check: CheckResult, accounting: Accounting, spec: TableSpec) -> None:
    """Fail when a join finds several rows for one, which repeats that row: the usual mistake with joins."""
    assert spec.expect is not None
    meant = {f"the join with {join.relation.what}" for join in spec.expect.joins if join.many}
    wrong = [(join, count) for join, count in accounting.added if join not in meant]
    if not wrong or check.status is Status.ERROR:
        return
    check.status = Status.worst([check.status, Status.FAIL])
    for join, count in wrong:
        check.message += (
            f". {join[0].upper()}{join[1:]} finds several rows for one row of the input, which adds "
            f"{counted(count, 'row')}: join on columns that are unique there, or set many: true if this is meant"
        )


def explain_sources(outcome: RowsOutcome, accounting: Accounting) -> None:
    """Name a source of a union that seems to be left out, or to be there twice."""
    if outcome.partial or not outcome.different or accounting.grouped:
        return
    repeated = outcome.kinds.get("duplicate_in_target", 0)
    for number, verb in ((outcome.different - repeated, "are missing or older"), (repeated, "are repeated")):
        named = [name for name, _, kept in accounting.parts if kept and kept == number]
        if len(named) == 1 and (number == outcome.different):
            done = "it was probably loaded twice" if number == repeated else "it was probably left out"
            outcome.result.message += f". {named[0]} gives {counted(number, 'row')}, and as many {verb}: {done}"


def explain_row_count(check: CheckResult, accounting: Accounting) -> None:
    """Say how many rows the input had and where they went."""
    if check.status is not Status.ERROR and accounting.grouped:
        measure = next((m for m in check.measures if m.source_value is not None), None)
        accounting = replace(accounting, groups=int(measure.source_value or 0) if measure else None)
    measure = next((m for m in check.measures if m.source_value is not None and m.target_value is not None), None)
    if measure is None or check.status is Status.ERROR:
        return
    wanted, there = int(measure.source_value or 0), int(measure.target_value or 0)
    if not wanted and not there:
        check.message += f". {accounting.text()}"
        return
    if wanted == there:
        said = f"{counted(there, 'row')}, as expected"
    else:
        more = "more" if there > wanted else "fewer"
        said = f"{counted(there, 'row')}, {abs(there - wanted):,} {more} than the {wanted:,} expected"
        if ", within the tolerance" in check.message:
            said += ", within the tolerance" + check.message.split(", within the tolerance", 1)[1]
    check.message = f"{said}: {accounting.text()}"


def explain_schema(check: CheckResult, gaps: Sequence[tuple[str, str]], pairing: Pairing) -> None:
    """Name the columns that nothing is known about."""
    extra = {column.name for column in pairing.extra}
    unknown = [name for name, _ in gaps if name in extra]
    check.message = check.message.split(". ")[0] if pairing.extra and not check.measures else check.message
    if unknown:
        verb = "isn't" if len(unknown) == 1 else "aren't"
        check.message += (
            f". {counted(len(unknown), 'column')} {verb} validated, because expect.columns doesn't say what "
            f"{'it holds' if len(unknown) == 1 else 'they hold'}: {listed(unknown)}"
        )
