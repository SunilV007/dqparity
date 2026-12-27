"""History tables (SCD type 2): each version of a row has a period, and one version of each key is current."""

from __future__ import annotations

import time
from collections.abc import Sequence
from typing import Any

from .checks import counted
from .compare import choose, decode, display
from .connections.spark_table import SparkSide
from .errors import ConfigError
from .model import CheckResult, Column, Family, Field, HistorySpec, Measure, Mismatch, RuleKind, RuleSpec, Side, Status
from .rulebook import Found, find_column, verdict

_FROM, _TO, _OPEN, _CURRENT, _NEXT = (
    "dqparity_from",
    "dqparity_to",
    "dqparity_open",
    "dqparity_current",
    "dqparity_next",
)
_SAME, _FIRST, _ALIVE = "dqparity_same", "dqparity_first", "dqparity_alive"
_NO_END = "TIMESTAMP_NTZ'9999-01-01'"
_SAMPLE = 20


class History:
    """The versions of a history table, and what can be wrong with their periods."""

    def __init__(self, table: Side, spec: HistorySpec, keys: Sequence[str]) -> None:
        if not isinstance(table, SparkSide):
            raise ConfigError("history needs a table of the lakehouse or catalog")
        self._table = table
        self._relation = table.relation
        self._sql = table.dialect
        self._spec = spec
        columns = table.columns()
        self._columns = columns
        self._keys = [find_column(name, columns, "keys names ") for name in keys]
        self._start = self._period(spec.start, "from")
        self._end = self._period(spec.end, "to")
        # One type for all of them. Instants stay instants: as clock readings, those of an autumn night change places.
        instant = self._start.type.instant or self._end.type.instant
        self._moment = "TIMESTAMP" if instant else "TIMESTAMP_NTZ"
        self._last = self._as_moment(_NO_END if spec.no_end is None else self._sql.literal(spec.no_end))
        end = self._sql.quote(self._end.name)
        self._open = f"({end} IS NULL OR {self._as_moment(end)} >= {self._last})"
        self.current = self._flag() or self._open

    def _period(self, name: str, setting: str) -> Column:
        column = find_column(name, self._columns, f"history.{setting} names ")
        if column.type.family not in (Family.DATE, Family.TIMESTAMP):
            raise ConfigError(f"history.{setting} names {column.name}, a {column.type.native} without dates")
        return column

    def _as_moment(self, sql: str) -> str:
        return f"CAST({sql} AS {self._moment})"

    def _flag(self) -> str | None:
        """The condition that a row is current: a column that says so, or a condition of the user's own."""
        written = self._spec.current
        if written is None:
            return None
        if not self._spec.current_is_column:
            return f"({written}\n)"
        column = find_column(written, self._columns, "history.current names ")
        if column.type.family not in (Family.BOOLEAN, Family.NUMBER):
            raise ConfigError(
                f"history.current names {column.name}, which is {column.type.native}. Give a condition in its place, "
                f"such as {column.name} = 'Y'"
            )
        return f"({self._sql.quote(column.name)} = {'true' if column.type.family is Family.BOOLEAN else '1'})"

    @property
    def names(self) -> frozenset[str]:
        """The columns that describe the periods. They are checked here, and not against the input."""
        flag = [self._spec.current] if self._spec.current_is_column and self._spec.current else []
        return frozenset(name.casefold() for name in (self._spec.start, self._spec.end, *flag))

    def _versions(self, compared: Sequence[str]) -> str:
        """Every version with the start of the next one of its key."""
        read = self._sql._source(self._relation) + self._sql._where(self._relation)
        quote = self._sql.quote
        keys = ", ".join(quote(column.name) for column in self._keys)
        in_order = f"PARTITION BY {keys} ORDER BY {_FROM}, coalesce({_TO}, {self._last}), {_CURRENT}"
        values = ", ".join(quote(name) for name in compared)
        step = f" + INTERVAL {self._spec.step_sql}" if self._spec.step_sql else ""
        joins = f"lag({_TO}) OVER w{step} = {_FROM}"
        same = f"to_json(struct({values})) = lag(to_json(struct({values}))) OVER w AND {joins}" if values else "false"
        rows = (
            f"SELECT *, {self._as_moment(quote(self._start.name))} AS {_FROM}, "
            f"{self._as_moment(quote(self._end.name))} AS {_TO}, {self._open} AS {_OPEN}, "
            f"coalesce({self.current}, false) AS {_CURRENT} FROM {read}"
        )
        return (
            f"SELECT *, lead({_FROM}) OVER w AS {_NEXT}, coalesce({same}, false) AS {_SAME}, "
            f"row_number() OVER w = 1 AS {_FIRST}, "
            f"count_if({_CURRENT}) OVER (PARTITION BY {keys}) AS {_ALIVE} FROM ({rows}) AS a WINDOW w AS ({in_order})"
        )

    def _problems(self) -> list[tuple[RuleSpec, str]]:
        """What can be wrong with a version, and the condition that finds it."""
        spec = self._spec
        step = f" + INTERVAL {spec.step_sql}" if spec.step_sql else ""
        follows = f"{_TO}{step}"

        def rule(kind: RuleKind, name: str, severity: Status = Status.FAIL) -> RuleSpec:
            return RuleSpec(kind, name, severity=severity)

        found = [
            (rule("one_current", "a key has at most one current row"), f"{_CURRENT} AND {_ALIVE} > 1"),
            (rule("start", f"every version has a value in {self._start.name}"), f"{_FROM} IS NULL"),
            (rule("order", "no version ends before it starts"), f"NOT {_OPEN} AND {_TO} < {_FROM}"),
            (
                rule("overlap", "the versions of a key don't overlap"),
                f"{_NEXT} IS NOT NULL AND ({_OPEN} OR {_NEXT} < {follows})",
            ),
        ]
        if spec.gaps != "ignore":
            gap = f"{_NEXT} IS NOT NULL AND NOT {_OPEN} AND {_NEXT} > {follows}"
            found.append((rule("gap", "the versions of a key leave no gap", Status(spec.gaps)), gap))
        if spec.current is not None:
            name = f"a version is current exactly when {self._end.name} is open"
            found.append((rule("flag", name), f"{_CURRENT} <> {_OPEN}"))
        return found

    def check(self, compared: Sequence[str]) -> tuple[CheckResult, list[Mismatch]]:
        """Look at the periods of every version. `compared` are the columns whose changes make a new version."""
        started = time.monotonic()
        versions = self._versions(compared)
        problems = self._problems()
        unchanged = RuleSpec("unchanged", "a new version differs from the one before", severity=Status.WARN)
        problems.append((unchanged, _SAME))
        counts = "".join(f", count_if({condition}) AS n{index}" for index, (_, condition) in enumerate(problems))
        ended, following = (f"unix_micros(CAST({name} AS TIMESTAMP))" for name in (_TO, _NEXT))
        away = f"CASE WHEN NOT {_OPEN} THEN {following} - {ended} END"
        steps = f"min({away}), max({away}), count({away})"
        sql = (
            f"SELECT count(*), count_if({_FIRST}), count_if({_FIRST} AND {_ALIVE} > 0), {steps}{counts} "
            f"FROM ({versions}) AS v"
        )
        rows, keys, alive, least, most, followed, *numbers = self._table.rows(sql)[0]
        found = []
        for (rule, _), number in zip(problems, numbers, strict=True):
            item = Found(rule, broken=int(number))
            if item.broken:
                item.fail()
            found.append(item)
        gap = next((item for item in found if item.rule.kind == "gap"), None)
        if gap and gap.broken == followed and followed and least == most:
            # Every period stops the same time before the next: that is how the table writes its ends.
            gap.detail = f"it is always the same: if a period ends just before the next one, set step to {_step(least)}"
        status, message = verdict(found, int(rows), True)
        if status is Status.PASS:
            message = f"{counted(int(rows), 'version')} of {counted(int(keys), 'key')}, {int(alive):,} of them current"
        measures = [
            Measure("rows", Status.PASS, target_value=str(rows)),
            *(item.measure() for item in found),
        ]
        result = CheckResult("history", status, message, measures, target_sql=sql, seconds=time.monotonic() - started)
        wrong = [(rule, condition) for (rule, condition), item in zip(problems, found, strict=True) if item.broken]
        return result, self._sample(versions, wrong)

    def _sample(self, versions: str, wrong: Sequence[tuple[RuleSpec, str]]) -> list[Mismatch]:
        """Some versions with each problem, by their keys and the start of their period."""
        fields = []
        for column in (*self._keys, self._start):
            how = choose(column.type, column.type)
            if isinstance(how, str):
                return []
            fields.append(Field(column, how))
        texts = ", ".join(f"{self._sql.text(field)} AS c{index}" for index, field in enumerate(fields))
        order = ", ".join(f"c{index}" for index in range(len(fields)))
        found = []
        for rule, condition in wrong:
            rows = self._table.rows(
                self._sql._first(f"{texts} FROM ({versions}) AS v WHERE {condition}", order, _SAMPLE)
            )
            for row in rows:
                named: dict[str, Any] = {
                    field.column.name: display(decode(text, field.how), field.how)
                    for field, text in zip(fields, row, strict=True)
                }
                found.append(Mismatch("breaks_rule", named, reason=rule.name))
        return found


def _step(micros: int) -> str:
    """A time as `step` takes it, such as 1d."""
    for unit, size in (("d", 86_400_000_000), ("h", 3_600_000_000), ("m", 60_000_000), ("s", 1_000_000), ("ms", 1000)):
        if micros % size == 0:
            return f"{micros // size}{unit}"
    return f"{micros}us"
