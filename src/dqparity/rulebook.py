"""Rules on the data of one table: unique keys, values that must be there, allowed values, references and conditions."""

from __future__ import annotations

import difflib
import time
from collections.abc import Callable, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from typing import Any
from zoneinfo import ZoneInfo

from .checks import counted
from .compare import choose, decode, display
from .errors import ConfigError, DQParityError, describe
from .model import CheckResult, Column, Family, Field, How, Measure, Mismatch, Relation, RuleSpec, Side, Status
from .reasons import shown

_ROW, _OTHER, _VALUE = "dqparity_a", "dqparity_b", "dqparity_v"
_NAMED = 3  # broken rules that the message names
_AT_ONCE = 4
_AHEAD = timedelta(days=1)  # a newer date than this isn't a load time: such as 9999-12-31
_EMPTY = "The table is empty, so its rules had no rows to look at"


def rules(
    *,
    unique: str | Sequence[str] | Sequence[Sequence[str]] | None = None,
    not_null: str | Sequence[str] | None = None,
    allowed: Mapping[str, Sequence[Any]] | None = None,
    between: Mapping[str, Sequence[Any]] | None = None,
    refers_to: Mapping[str, str | Mapping[str, Any]] | None = None,
    conditions: str | Sequence[str] | Mapping[str, str] | None = None,
    fresh: Mapping[str, str] | None = None,
    warn: Mapping[str, Any] | None = None,
    keys: Sequence[str] | str | None = None,
    **options: Any,
) -> dict[str, Any]:
    """Rules that the rows of a table must keep, as the words of a check file.

    `unique` is a column, a list of columns that are unique together, or a list of such lists. `not_null` names columns
    that always have a value. `allowed` lists the values of a column, and `between` gives its lowest and highest value,
    either of which can be None. `refers_to` names the table and column that must have each value:
    {"customer_id": "gold.dim_customer.customer_id"}. `conditions` are expressions that must hold, best under a name:
    {"ships after the order": "shipped_on >= ordered_on"}. `fresh` says how old the newest value of a column may be,
    such as {"loaded_at": "1d"}. An empty value only breaks `not_null`. `warn` holds rules, made with `rules` too, that
    give a warning in place of a failure. `keys` identify a row in the report. `options` are other settings of a check
    file, such as `show_values`.
    """

    def many(value: Any) -> Any:
        return [value] if isinstance(value, str) else value

    given = {
        "unique": many(unique),
        "not_null": many(not_null),
        "allowed": allowed,
        "between": between,
        "refers_to": refers_to,
        "conditions": conditions,
        "fresh": fresh,
        "warn": None if warn is None else only_rules(warn),
    }
    document = {
        "keys": many(keys),
        "rules": {name: _plain(value) for name, value in given.items() if value is not None},
        **options,
    }
    return {name: value for name, value in document.items() if value is not None}


def only_rules(document: Mapping[str, Any]) -> Any:
    """The rules themselves, from what `rules` returns or as they are."""
    return document["rules"] if isinstance(document, Mapping) and "rules" in document else document


def _plain(value: Any) -> Any:
    """Lists and dicts of the basic kinds, which YAML can write."""
    if isinstance(value, Mapping):
        return {name: _plain(item) for name, item in value.items()}
    return [_plain(item) for item in value] if isinstance(value, list | tuple | set | range) else value


@dataclass
class Found:
    """What came of one rule. `broken` is how many rows break it."""

    rule: RuleSpec
    status: Status = Status.PASS
    broken: int = 0
    detail: str = ""

    def fail(self, detail: str = "") -> None:
        self.status, self.detail = self.rule.severity, detail

    def refuse(self, error: Exception) -> None:
        self.status, self.detail = Status.ERROR, describe(error)

    def measure(self) -> Measure:
        broken = None if self.status is Status.ERROR else str(self.broken)
        message = self.rule.name + (f" ({self.detail})" if self.detail else "")
        columns = ", ".join(self.rule.columns) or None
        return Measure(self.rule.kind, self.status, columns, target_value=broken, message=message)

    def said(self) -> str:
        if self.status is Status.ERROR:
            return f"{self.rule.name}: couldn't be checked, {self.detail}"
        by = f"broken by {counted(self.broken, 'row')}" if self.broken else "broken"
        return f"{self.rule.name}: {by}" + (f" ({self.detail})" if self.detail else "")


def find_column(name: str, columns: Sequence[Column], before: str = "") -> Column:
    """The column with this name, in any case. `before` starts the message when there is none."""
    for same in (str, str.casefold):
        found = next((column for column in columns if same(column.name) == same(name)), None)
        if found:
            return found
    close = difflib.get_close_matches(name.casefold(), [column.name.casefold() for column in columns], n=1)
    meant = next((column.name for column in columns if close and column.name.casefold() == close[0]), None)
    hint = f". Did you mean {meant}?" if meant else ""
    raise ConfigError(f"{before}{name}{', which' if before else ''} isn't a column of the table{hint}")


class RuleBook:
    """The rules of one table, and the queries that find the rows breaking them.

    Rules on single rows are all counted in one pass over the table. The SQL is what every engine understands, so
    that a table in a warehouse can have rules too.
    """

    def __init__(
        self,
        table: Side,
        rules: Sequence[RuleSpec],
        others: Callable[[Relation], Side],
        *,
        keys: Sequence[str] = (),
        time_zone: str = "UTC",
        show_values: bool = False,
        show_keys: bool = True,
        sample: int = 20,
    ) -> None:
        self._table = table
        self._sql = table.dialect
        self._rules = rules
        self._others = others
        self._zone = time_zone
        self._show_values, self._show_keys, self._sample = show_values, show_keys, sample
        self._columns = table.columns()
        self._keys = [find_column(name, self._columns, "keys names ") for name in keys]
        self._rows = f"(SELECT * FROM {self._read(table)}) AS {_ROW}"
        self._now: datetime | None = None

    def check(self) -> tuple[CheckResult, list[Mismatch]]:
        started = time.monotonic()
        if any(rule.kind == "fresh" for rule in self._rules):
            self._now = self._table.now()
        found = [Found(rule) for rule in self._rules]
        single = [item for item in found if item.rule.kind not in ("unique", "refers_to")]
        rest = [item for item in found if item not in single]
        with ThreadPoolExecutor(max_workers=_AT_ONCE, thread_name_prefix="dqparity-rule") as pool:
            counting = pool.submit(self._count_rows, single)
            for item in pool.map(self._look, rest):
                assert item is not None
            total, sql = counting.result()
            samples = list(pool.map(self._sampled, found if total else []))
        result = CheckResult(
            "rules",
            *verdict(found, total, bool(self._sampling_keys())),
            measures=[Measure("rows", Status.PASS, target_value=str(total)), *(item.measure() for item in found)],
            target_sql=sql,
            seconds=time.monotonic() - started,
        )
        return result, [mismatch for sample in samples for mismatch in sample]

    # Reading

    def _read(self, side: Side) -> str:
        return side.dialect._source(side.relation) + side.dialect._where(side.relation)

    def _name(self, column: Column) -> str:
        return f"{_ROW}.{self._sql.quote(column.name)}"

    def _field(self, column: Column) -> Field | None:
        """How the column's values are read as text. None when it holds a kind of value that can't be."""
        how = choose(column.type, column.type, self._zone)
        return None if isinstance(how, str) else Field(column, how)

    # Rules on single rows

    def _count_rows(self, found: Sequence[Found]) -> tuple[int, str]:
        """Count the rows that break each rule, all in one query. Returns the number of rows in the table."""
        wanted: list[tuple[Found, list[str]]] = []
        for item in found:
            try:
                wanted.append((item, self._counted(item.rule)))
            except DQParityError as error:
                item.refuse(error)
        number = f"{self._sql._count}(*)"
        parts = [f"{self._sql._count}(CASE WHEN {part} THEN 1 END)" for _, counts in wanted for part in counts]
        columns = ", ".join(f"{part} AS n{index}" for index, part in enumerate([number, *parts]))
        sql = f"SELECT {columns} FROM {self._rows}"
        try:
            total, *numbers = self._table.rows(sql)[0]
        except Exception:
            # One expression can spoil the whole query, so each rule gets its own to find out which.
            total = self._table.rows(f"SELECT {number} AS n0 FROM {self._rows}")[0][0]
            if not wanted:
                raise
            for item, counts in wanted:
                columns = ", ".join(
                    f"{self._sql._count}(CASE WHEN {part} THEN 1 END) AS n{index}" for index, part in enumerate(counts)
                )
                try:
                    self._settle(item, self._table.rows(f"SELECT {columns} FROM {self._rows}")[0])
                except Exception as error:
                    item.refuse(error)
            return int(total), sql
        for item, counts in wanted:
            self._settle(item, [numbers.pop(0) for _ in counts])
        return int(total), sql

    def _counted(self, rule: RuleSpec) -> list[str]:
        """The conditions to count for a rule: the rows that break it, and those that say nothing."""
        if rule.kind == "fresh":
            return [self._recent(rule)]
        broken = self._broken(rule)
        if rule.kind != "conditions":
            return [broken]
        # NULL is neither true nor false, and no engine calls it either in a CASE.
        silent = f"CASE WHEN ({rule.sql}\n) THEN 0 WHEN NOT ({rule.sql}\n) THEN 0 ELSE 1 END = 1"
        return [broken, silent]

    def _settle(self, item: Found, numbers: Sequence[Any]) -> None:
        if item.rule.kind == "fresh":
            if not int(numbers[0]):
                item.fail(self._newest(item.rule))
            return
        item.broken = int(numbers[0])
        if item.broken:
            item.fail()
        if len(numbers) > 1 and int(numbers[1]):
            item.detail = f"it gives NULL for {counted(int(numbers[1]), 'row')}, which doesn't break it"

    def _broken(self, rule: RuleSpec) -> str:
        """Whether a row breaks the rule. An empty value only breaks not_null."""
        if rule.kind == "conditions":
            return f"NOT ({rule.sql}\n)"
        column = find_column(rule.columns[0], self._columns)
        name = self._name(column)
        if rule.kind == "not_null":
            return f"{name} IS NULL"
        if rule.kind == "refers_to":
            return self._lost(rule, column)
        if rule.kind == "allowed":
            values = ", ".join(self._constant(value, column) for value in rule.values)
            return f"{name} NOT IN ({values})"
        low, high = rule.values
        parts = [] if low is None else [f"{name} < {self._constant(low, column)}"]
        if high is not None:
            whole_day = column.type.family is Family.TIMESTAMP and _is_day(high)
            # The last day counts to its end.
            limit = _moment(high) + timedelta(days=1) if whole_day else high
            parts.append(f"{name} {'>=' if whole_day else '>'} {self._constant(limit, column)}")
        if column.type.family is Family.FLOAT and self._sql.name == "spark":
            parts.append(f"isnan({name})")
        return f"({' OR '.join(parts)})"

    def _constant(self, value: Any, column: Column) -> str:
        """The value as a constant that the engine compares with the column without converting the column."""
        family = column.type.family
        if family in (Family.NUMBER, Family.FLOAT):
            if isinstance(value, int | float | Decimal) and not isinstance(value, bool):
                return self._sql.literal(Decimal(str(value)))
        elif family in (Family.TEXT, Family.GUID):
            if isinstance(value, str):
                return self._sql.literal(value)
            why = ": YAML reads yes, no, on and off as true or false" if isinstance(value, bool) else ""
            raise ConfigError(f"{column.name} holds text, and {value} isn't a text. Put quotes around it{why}")
        elif family is Family.BOOLEAN:
            if value in (0, 1):  # which true and false equal as well
                names = ("FALSE", "TRUE") if self._sql.name in ("spark", "postgres") else ("0", "1")
                return names[int(value)]
        elif family in (Family.DATE, Family.TIMESTAMP):
            moment = _moment(value)
            if moment is not None and family is Family.DATE and moment.time() == datetime.min.time():
                return self._sql.literal(moment.date())
            if moment is not None and family is Family.TIMESTAMP:
                if moment.tzinfo is None and column.type.instant:
                    moment = moment.replace(tzinfo=_zone(self._zone))
                elif moment.tzinfo is not None and not column.type.instant:
                    moment = moment.astimezone(_zone(self._zone)).replace(tzinfo=None)
                return self._sql.literal(moment.astimezone(UTC) if moment.tzinfo else moment)
        raise ConfigError(f"{column.name} is {column.type.native}, which can't be compared with {value!r}")

    # How new the newest row is

    def _limits(self, column: Column, age: timedelta) -> tuple[str, str]:
        """The oldest and newest value that count as recent."""
        first, last = (self._clock(column, moment) for moment in (-age, _AHEAD))
        if column.type.family is Family.DATE:
            return self._sql.literal(first.date()), self._sql.literal(last.date())
        return self._sql.literal(first), self._sql.literal(last)

    def _clock(self, column: Column, shift: timedelta = timedelta()) -> datetime:
        """The current moment, as the column writes moments down."""
        assert self._now is not None
        moment = self._now + shift
        if column.type.instant:
            return moment.astimezone(UTC)
        # As with a cut-off: the server's own zone, unless the check names one.
        zone = self._now.tzinfo if self._zone.upper() == "UTC" else _zone(self._zone)
        return moment.astimezone(zone).replace(tzinfo=None)

    def _recent(self, rule: RuleSpec) -> str:
        column = find_column(rule.columns[0], self._columns)
        if column.type.family not in (Family.DATE, Family.TIMESTAMP):
            raise ConfigError(f"{column.name} is {column.type.native}. fresh needs a column with dates")
        assert rule.age is not None
        first, last = self._limits(column, rule.age)
        return f"{self._name(column)} >= {first} AND {self._name(column)} <= {last}"

    def _newest(self, rule: RuleSpec) -> str:
        """How old the newest value is, in words."""
        column = find_column(rule.columns[0], self._columns)
        field = self._field(column)
        assert field is not None and rule.age is not None
        name, (_, last) = self._name(column), self._limits(column, rule.age)
        value = f"{self._sql.text(field)} AS c0 FROM {self._rows} WHERE {name} <= {last}"
        rows = self._table.rows(self._sql._first(value, f"{name} DESC", 1))
        newest = decode(rows[0][0], field.how) if rows else None
        if not isinstance(newest, date):
            return "it has no date up to now"
        if not isinstance(newest, datetime):
            newest = datetime(newest.year, newest.month, newest.day)
        old = self._clock(column).replace(tzinfo=None) - newest
        return f"the newest is {_age(old)} old"

    # Rules that need a query of their own

    def _look(self, item: Found) -> Found:
        try:
            if item.rule.kind == "unique":
                self._repeats(item)
            else:
                self._references(item)
        except Exception as error:
            item.refuse(error)
        return item

    def _groups(self, rule: RuleSpec) -> tuple[list[Column], str]:
        """The unique columns, and the groups of rows that have the same values in them."""
        columns = [find_column(name, self._columns) for name in rule.columns]
        names = [self._name(column) for column in columns]
        there = " AND ".join(f"{name} IS NOT NULL" for name in names)
        count = f"{self._sql._count}(*)"
        return columns, f"FROM {self._rows} WHERE {there} GROUP BY {', '.join(names)} HAVING {count} > 1"

    def _repeats(self, item: Found) -> None:
        _, groups = self._groups(item.rule)
        count = self._sql._count
        sql = f"SELECT {count}(*) AS n0, SUM(n) AS n1 FROM (SELECT {count}(*) AS n {groups}) AS g"
        repeated, rows = self._table.rows(sql)[0]
        if int(repeated):
            item.broken = int(rows)
            item.fail(f"{counted(int(repeated), 'value')} {'is' if int(repeated) == 1 else 'are'} there more than once")

    def _lost(self, rule: RuleSpec, column: Column) -> str:
        """Whether a row's value isn't in the other table."""
        assert rule.other is not None and rule.other_column is not None
        side = self._others(rule.other)
        try:
            there = find_column(rule.other_column, side.columns())
        except ConfigError as error:
            raise ConfigError(f"{rule.other.what}: {error}") from None
        mine, theirs = self._name(column), side.dialect.quote(there.name)
        if (column.type.family is Family.TEXT) != (there.type.family is Family.TEXT):
            # Such as 7 and "7": compared as text, since an engine may fail on a text that isn't a number.
            how = choose(column.type, there.type, self._zone)
            if isinstance(how, str):
                raise ConfigError(f"{column.name} and {rule.other.what}.{there.name}: {how}")
            mine, theirs = self._sql.text(Field(column, how)), side.dialect.text(Field(there, how))
        # The other table's value has a name of its own, so that nothing in it can be taken for a column of this one.
        values = f"SELECT {theirs} AS {_VALUE} FROM {self._read(side)}"
        found = f"SELECT 1 FROM ({values}) AS {_OTHER} WHERE {_OTHER}.{_VALUE} = {mine}"
        return f"{self._name(column)} IS NOT NULL AND NOT EXISTS ({found})"

    def _references(self, item: Found) -> None:
        column = find_column(item.rule.columns[0], self._columns)
        count, where = self._sql._count, self._broken(item.rule)
        sql = f"SELECT {count}(*) AS n0, {count}(DISTINCT {self._name(column)}) AS n1 FROM {self._rows} WHERE {where}"
        rows, values = map(int, self._table.rows(sql)[0])
        if rows:
            item.broken = rows
            item.fail(f"{counted(values, 'value')} {'is' if values == 1 else 'are'}n't there")

    # Which rows

    def _sampling_keys(self) -> list[Column]:
        """What a row is shown by: the keys, or the columns that a rule says are unique."""
        if self._keys or not self._show_keys:
            return self._keys if self._show_keys else []
        named = {column.name.casefold(): column for column in self._columns}
        unique = (rule.columns for rule in self._rules if rule.kind == "unique")
        found = next((columns for columns in unique if all(name.casefold() in named for name in columns)), ())
        return [named[name.casefold()] for name in found]

    def _sampled(self, item: Found) -> list[Mismatch]:
        """Some of the rows that break a rule. Failing to read them doesn't change the outcome."""
        if not item.broken or item.status is Status.ERROR:
            return []
        try:
            return self._repeated(item) if item.rule.kind == "unique" else self._breaking(item)
        except Exception:
            return []

    def _breaking(self, item: Found) -> list[Mismatch]:
        keys = [field for column in self._sampling_keys() if (field := self._field(column))]
        if not keys:
            return []
        column = self._field(find_column(item.rule.columns[0], self._columns)) if item.rule.columns else None
        fields = [*keys, *([column] if column else [])]
        texts = ", ".join(f"{self._sql.text(field)} AS c{index}" for index, field in enumerate(fields))
        order = ", ".join(f"c{index}" for index in range(len(keys)))
        where = self._broken(item.rule)
        rows = self._table.rows(self._sql._first(f"{texts} FROM {self._rows} WHERE {where}", order, self._sample))
        found = []
        for row in rows:
            named = {field.column.name: _shown(text, field.how) for field, text in zip(keys, row, strict=False)}
            value = shown(decode(row[-1], column.how), column.how, self._show_values) if column else None
            name = column.column.name if column else None
            found.append(Mismatch("breaks_rule", named, name, target_value=value, reason=item.rule.name))
        return found

    def _repeated(self, item: Found) -> list[Mismatch]:
        columns, groups = self._groups(item.rule)
        fields = [field for column in columns if (field := self._field(column))]
        if not self._show_keys or len(fields) < len(columns):
            return []
        # Rows of a group have the same values, so that any of them will do.
        texts = ", ".join(f"MIN({self._sql.text(field)}) AS c{index}" for index, field in enumerate(fields))
        count = f"{self._sql._count}(*) AS n"
        rows = self._table.rows(self._sql._first(f"{texts}, {count} {groups}", "n DESC, c0", self._sample))
        found = []
        for *values, number in rows:
            named = {field.column.name: _shown(text, field.how) for field, text in zip(fields, values, strict=True)}
            found.append(Mismatch("breaks_rule", named, reason=f"{item.rule.name}: {counted(int(number), 'row')}"))
        return found


def verdict(found: Sequence[Found], total: int, keyed: bool) -> tuple[Status, str]:
    status = Status.worst(item.status for item in found)
    order = list(Status)
    wrong = sorted((item for item in found if item.status is not Status.PASS), key=lambda i: -order.index(i.status))
    if not wrong:
        if not total:
            return Status.WARN, _EMPTY
        held = "The rule holds" if len(found) == 1 else f"All {len(found)} rules hold"
        return status, f"{held} for {counted(total, 'row')}"
    said = "; ".join(item.said() for item in wrong[:_NAMED])
    more = f"; and {len(wrong) - _NAMED} more" if len(wrong) > _NAMED else ""
    verb = "doesn't" if len(wrong) == 1 else "don't"
    hint = "" if keyed or not any(item.broken for item in wrong) else ". Give keys to see which rows"
    return status, f"{len(wrong)} of {counted(len(found), 'rule')} {verb} hold: {said}{more}{hint}"


def _shown(text: str | None, how: How) -> str | None:
    return display(decode(text, how), how)


def _zone(name: str) -> Any:
    return UTC if name.upper() == "UTC" else ZoneInfo(name)


def _is_day(value: Any) -> bool:
    """Whether a day is meant, and not midnight."""
    if isinstance(value, str):
        return len(value.strip()) <= len("2026-01-01")
    return isinstance(value, date) and not isinstance(value, datetime)


def _moment(value: Any) -> Any:
    """A date, a date-time or an ISO text of one, as a date-time. None for anything else."""
    if isinstance(value, str):
        try:
            return datetime.fromisoformat(value.strip())
        except ValueError:
            return None
    if isinstance(value, datetime):
        return value
    return datetime(value.year, value.month, value.day) if isinstance(value, date) else None


def _age(old: timedelta) -> str:
    """Such as "3 days"."""
    minutes = max(0, int(old.total_seconds() // 60))
    for size, noun in ((1440, "day"), (60, "hour")):
        if minutes >= 2 * size:
            return counted(minutes // size, noun)
    return counted(minutes, "minute")
