"""The schema, row count and totals checks."""

from __future__ import annotations

import math
import time
from collections.abc import Callable, Collection, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, replace
from datetime import timedelta
from decimal import Decimal, localcontext
from typing import Any, Literal, TypeVar

from .compare import display, normalise
from .errors import describe
from .model import (
    CheckResult,
    CheckSpec,
    ColumnType,
    Family,
    How,
    Measure,
    Metric,
    MetricKind,
    Pair,
    Pairing,
    Side,
    Status,
    Window,
)
from .reasons import duration, shown

MetricKey = tuple[str | None, str]
Level = Literal["fail", "warn", "ignore"]
_Source = TypeVar("_Source")
_Target = TypeVar("_Target")

_ROWS: MetricKey = (None, "rows")
_AGGREGATES: tuple[MetricKind, ...] = ("sum", "min", "max")
_ORDERED: tuple[MetricKind, ...] = ("min", "max", "nulls")
_METRICS: dict[Family, tuple[MetricKind, ...]] = {
    Family.NUMBER: ("sum", "min", "max", "nulls"),
    Family.FLOAT: ("sum", "min", "max", "nulls"),
    Family.BOOLEAN: ("sum", "nulls"),
    Family.DATE: _ORDERED,
    Family.TIMESTAMP: _ORDERED,
    Family.TIME: _ORDERED,
    Family.TEXT: ("length", "nulls"),
    Family.BINARY: ("length", "nulls"),
    Family.GUID: ("nulls",),
}
# How a metric reads in a message, when its own name doesn't read well.
_SPOKEN = {"nulls": "number of NULLs", "length": "total length"}
_NAMES = {"length": "text_length"}  # as `metrics` calls them
BOTH_EMPTY = "Both sides have 0 rows, so nothing was compared"
_FLOAT_PRECISION = 1e-9
_GUID_LENGTH = 36
_LISTED = 5


NO_SUCH_COLUMN = "No column has these totals, so none were compared"


def wanted_metrics(spec: CheckSpec, how: How) -> tuple[MetricKind, ...]:
    """The totals that this check compares for a column compared like this."""
    kinds = _METRICS[how.family]
    if spec.metrics is None:
        return kinds
    return tuple(kind for kind in kinds if _NAMES.get(kind, kind) in spec.metrics)


def _to_read(spec: CheckSpec, how: How) -> tuple[MetricKind, ...]:
    """What has to be read to judge them: a float's allowance needs all three, and hiding a lone value the NULLs."""
    wanted = set(wanted_metrics(spec, how))
    if how.family is Family.FLOAT and wanted & set(_AGGREGATES):
        wanted |= set(_AGGREGATES)
    if "sum" in wanted:
        wanted.add("nulls")
    return tuple(kind for kind in _METRICS[how.family] if kind in wanted)


def both_sides(source: Callable[[], _Source], target: Callable[[], _Target]) -> tuple[_Source, _Target]:
    """Run one job per side at the same time, each on its own thread."""
    with ThreadPoolExecutor(max_workers=2, thread_name_prefix="dqparity-side") as pool:
        first, second = pool.submit(source), pool.submit(target)
        return first.result(), second.result()


def select_pairs(pairs: Sequence[Pair], columns: Sequence[str] | None) -> tuple[list[Pair], list[str]]:
    """The pairs a check's `columns` setting names, and the names that match none."""
    if columns is None:
        return list(pairs), []
    pairing = Pairing(tuple(pairs), (), (), ())
    chosen: dict[str, Pair] = {}
    unknown = []
    for name in columns:
        pair = pairing.find(name)
        if pair is None:
            unknown.append(name)
        else:
            chosen[pair.name] = pair
    return list(chosen.values()), unknown


def counted(number: int, noun: str) -> str:
    """Such as "1 row" or "2,000 rows"."""
    return f"{number:,} {noun if number == 1 else noun + 's'}"


def listed(items: Sequence[str], separator: str = ", ") -> str:
    """The first few items, and how many more there are."""
    text = separator.join(items[:_LISTED])
    return f"{text} and {len(items) - _LISTED:,} more" if len(items) > _LISTED else text


# Schema


def check_schema(spec: CheckSpec, pairing: Pairing, calculated: Collection[str] = ()) -> CheckResult:
    """Whether the target has every source column, with a type that can hold its values.

    An expression's type can be wider than its values need, so for `calculated` columns only lost decimals count.
    """
    measures = [
        *_missing_columns(spec, pairing),
        *_type_problems(spec, pairing, calculated),
        *_not_compared(spec, pairing),
        *_extra_columns(spec, pairing),
    ]
    if measures:
        problems = [measure.message or "" for measure in measures]
        parts = [f"{counted(len(measures), 'schema problem')}: {listed(problems, '; ')}"]
    else:
        parts = [f"No schema problems in {counted(len(pairing.pairs), 'compared column')}"]
    if pairing.extra and spec.extra_columns == "ignore":
        names = listed([column.name for column in pairing.extra])
        parts.append(f"{counted(len(pairing.extra), 'extra column')} in target: {names}")
    return CheckResult("schema", Status.worst(measure.status for measure in measures), ". ".join(parts), measures)


def _status_for(level: Level, spec: CheckSpec) -> Status:
    return Status.WARN if level == "warn" else spec.severity


def _missing_columns(spec: CheckSpec, pairing: Pairing) -> list[Measure]:
    return [
        Measure(
            "column",
            spec.severity,
            column=column.name,
            source_value=column.type.native,
            message=f"{column.name} is missing in target",
        )
        for column in pairing.missing
    ]


def _not_compared(spec: CheckSpec, pairing: Pairing) -> list[Measure]:
    level = spec.types or "warn"
    if level == "ignore":
        return []
    return [
        Measure("column", _status_for(level, spec), column=name, message=f"{name} isn't compared: {why}")
        for name, why in pairing.not_compared
    ]


def _extra_columns(spec: CheckSpec, pairing: Pairing) -> list[Measure]:
    if spec.extra_columns == "ignore":
        return []
    return [
        Measure(
            "column",
            _status_for(spec.extra_columns, spec),
            column=column.name,
            target_value=column.type.native,
            message=f"{column.name} is only in target",
        )
        for column in pairing.extra
    ]


def _type_problems(spec: CheckSpec, pairing: Pairing, calculated: Collection[str] = ()) -> list[Measure]:
    measures = []
    for pair in pairing.pairs:
        given, kept = pair.source.type, pair.target.type
        if pair.name.casefold() in calculated and given.family is kept.family is Family.NUMBER:
            given = replace(given, whole_max=min(given.whole_max or 0, kept.whole_max or 0))
        problem = _type_problem(given, kept)
        if problem is None:
            continue
        level = spec.types or problem[0]
        if level == "ignore":
            continue
        measures.append(
            Measure(
                "type",
                _status_for(level, spec),
                column=pair.name,
                source_value=pair.source.type.native,
                target_value=pair.target.type.native,
                message=f"{pair.name}: {problem[1]}",
            )
        )
    return measures


def _type_problem(source: ColumnType, target: ColumnType) -> tuple[Level, str] | None:
    """What is wrong with storing `source` values in `target`, and how serious it is by default."""
    cannot_hold = f"target {target.native} can't hold every value of source {source.native}"
    if source.family is Family.TIMESTAMP and target.family is Family.DATE:
        if source.untyped:
            return "warn", "Power Query gives dates as date-times: check that the source's column is a date"
        return "fail", cannot_hold
    # A lakehouse has no GUID or TIME type, so storing them like this is expected.
    if source.family is Family.GUID and target.family is Family.TEXT:
        return ("fail", cannot_hold) if target.length is not None and target.length < _GUID_LENGTH else None
    if source.family is Family.TIME and target.family in (Family.TIMESTAMP, Family.TEXT):
        return None
    # MySQL writes its booleans as tinyint(1), and Fabric loads them as BOOLEAN.
    if source.native.lower().startswith("tinyint(1)") and target.family is Family.BOOLEAN:
        return None
    if source.family is not target.family:
        return "warn", f"source {source.native} is stored as {target.native}, a different kind of type"
    if _is_smaller(source, target):
        return "fail", cannot_hold
    return None


def _is_smaller(source: ColumnType, target: ColumnType) -> bool:
    if source.family is Family.NUMBER:
        if source.whole_max is None or target.whole_max is None:  # such as numeric without a precision: not known
            return False
        return target.scale < source.scale or target.whole_max < source.whole_max
    if source.widened:  # the source's own length or precision isn't known, and the other checks find what was cut
        return False
    if source.family in (Family.TIMESTAMP, Family.TIME):
        return target.scale < min(source.scale, 6)
    if source.family in (Family.TEXT, Family.BINARY):
        return target.length is not None and (source.length is None or target.length < source.length)
    return False


# Reading totals


@dataclass
class Totals:
    """The aggregates read from both sides. Keys are (pair name, metric)."""

    metrics: list[MetricKey]
    source: dict[MetricKey, Any]
    target: dict[MetricKey, Any]
    errors: dict[MetricKey, str]
    source_sql: str
    target_sql: str
    seconds: float


@dataclass
class _SideTotals:
    values: dict[MetricKey, Any]
    errors: dict[MetricKey, str]
    sql: str


def read_totals(
    source: Side, target: Side, pairs: Sequence[Pair], window: Window, spec: CheckSpec | None = None
) -> Totals:
    """Read the row count and every column's aggregates, or those that `spec` chooses, from both sides."""
    spec = spec or CheckSpec("totals")
    started = time.monotonic()
    source_metrics: dict[MetricKey, Metric] = {_ROWS: Metric("rows")}
    target_metrics: dict[MetricKey, Metric] = {_ROWS: Metric("rows")}
    for pair in pairs:
        for kind in _to_read(spec, pair.how):
            source_metrics[pair.name, kind] = Metric(kind, pair.source_field)
            target_metrics[pair.name, kind] = Metric(kind, pair.target_field)
    first, second = both_sides(
        lambda: _read_side(source, source_metrics, window.before_source),
        lambda: _read_side(target, target_metrics, window.before_target),
    )
    return Totals(
        metrics=list(source_metrics),
        source=first.values,
        target=second.values,
        errors={**first.errors, **second.errors},
        source_sql=first.sql,
        target_sql=second.sql,
        seconds=time.monotonic() - started,
    )


def _read_side(side: Side, metrics: dict[MetricKey, Metric], where: str | None) -> _SideTotals:
    """One query for everything; if that fails, one per column so a bad column can't hide the rest."""
    sql = ""
    try:
        sql = side.dialect.totals_query(side.relation, list(metrics.values()), where)
        return _SideTotals(_read_row(side, sql, metrics), {}, sql)
    except Exception:
        # Without a row count nothing can be said about the table, so this failure is left to the caller.
        found = _SideTotals(_read_metrics(side, {_ROWS: metrics[_ROWS]}, where), {}, sql)
    for name in dict.fromkeys(name for name, _ in metrics if name is not None):
        column = {key: metric for key, metric in metrics.items() if key[0] == name}
        try:
            found.values.update(_read_metrics(side, column, where))
        except Exception as error:
            found.errors.update(dict.fromkeys(column, describe(error)))
    return found


def _read_metrics(side: Side, metrics: dict[MetricKey, Metric], where: str | None) -> dict[MetricKey, Any]:
    return _read_row(side, side.dialect.totals_query(side.relation, list(metrics.values()), where), metrics)


def _read_row(side: Side, sql: str, metrics: dict[MetricKey, Metric]) -> dict[MetricKey, Any]:
    (row,) = side.rows(sql)
    return {key: normalise(value, metric) for (key, metric), value in zip(metrics.items(), row, strict=True)}


# Row count and totals


def check_row_count(spec: CheckSpec, totals: Totals, changed_since: int | None) -> CheckResult:
    """Whether both sides have the same number of rows, within the tolerance."""
    source, target = int(totals.source[_ROWS]), int(totals.target[_ROWS])
    difference = target - source
    status = Status.PASS
    if not source and not target:
        status, message = Status.WARN, BOTH_EMPTY
    elif not difference:
        message = f"Source and target both have {counted(source, 'row')}"
    else:
        fewer_or_more, of_or_against = ("fewer", "of") if difference < 0 else ("more", "against")
        noun = "row" if abs(difference) == 1 else "rows"
        message = (
            f"Target has {abs(difference):,} {fewer_or_more} {noun} than source ({target:,} {of_or_against} {source:,})"
        )
        if spec.tolerance.allows(source, target):
            message += f", within the tolerance of {spec.tolerance}"
        elif extra_rows(totals, changed_since):
            status = Status.WARN
            message += stale_hint(changed_since)
        else:
            status = spec.severity
    measure = Measure(
        "rows",
        status,
        source_value=str(source),
        target_value=str(target),
        difference=str(difference) if difference else None,
    )
    return _data_result("row_count", status, message, [measure], spec, totals)


def check_totals(
    spec: CheckSpec, totals: Totals, pairs: Sequence[Pair], changed_since: int | None, *, show_values: bool
) -> CheckResult:
    """Whether each column adds up to the same on both sides."""
    selected, unknown = select_pairs(pairs, spec.columns)
    chosen = [pair for pair in selected if wanted_metrics(spec, pair.how)]
    extra = extra_rows(totals, changed_since)
    measures = [_unknown_column(name) for name in unknown]
    differences: list[_Difference] = []
    for pair in chosen:
        for kind in wanted_metrics(spec, pair.how):
            key = (pair.name, kind)
            problem = totals.errors.get(key)
            if problem is None and (key not in totals.source or key not in totals.target):
                problem = "its totals weren't read"
            if problem is not None:
                measures.append(Measure("column", Status.ERROR, column=pair.name, message=problem))
                break
            found = _compare(kind, pair.how, totals, key, spec)
            status = Status.PASS
            if found is not None:
                differences.append(found)
                if not found.tolerated:
                    stale = extra and _old_rows_could_cause(kind, totals.source[key], totals.target[key], extra)
                    status = Status.WARN if stale else spec.severity
            measures.append(_measure(pair, kind, totals, key, status, found, show_values))
    status = Status.worst(measure.status for measure in measures)
    message = _totals_message(chosen, measures, differences)
    if selected and not chosen and not unknown:
        status, message = Status.WARN, NO_SUCH_COLUMN
    elif not chosen and not unknown:
        status, message = Status.WARN, "No columns can be compared, so no totals were checked"
    elif not totals.source[_ROWS] and not totals.target[_ROWS] and status in (Status.PASS, Status.WARN):
        status, message = Status.WARN, BOTH_EMPTY
    elif status is Status.WARN and extra and any(not found.tolerated for found in differences):
        message += stale_hint(changed_since)
    return _data_result("totals", status, message, measures, spec, totals)


def _data_result(
    check: str, status: Status, message: str, measures: list[Measure], spec: CheckSpec, totals: Totals
) -> CheckResult:
    return CheckResult(
        check,
        status,
        message,
        measures,
        tolerance=str(spec.tolerance),
        source_sql=totals.source_sql,
        target_sql=totals.target_sql,
        seconds=totals.seconds,
    )


def extra_rows(totals: Totals, changed_since: int | None) -> int:
    """How many more rows the target has, when rows updated after the cut-off could account for all of them."""
    extra = int(totals.target[_ROWS]) - int(totals.source[_ROWS])
    return extra if changed_since is not None and 0 < extra <= changed_since else 0


def _old_rows_could_cause(kind: str, source: Any, target: Any, extra: int) -> bool:
    """Whether a target holding the source's rows plus `extra` old ones could show these two values.

    More rows can't raise a minimum, lower a maximum or shorten a total length, so those are real differences.
    """
    if kind == "sum":
        return True
    if source is None:
        return kind != "nulls"
    if target is None:
        return False
    if kind == "min":
        return target <= source
    if kind == "nulls":
        return 0 <= target - source <= extra
    return target >= source


def stale_hint(changed_since: int | None) -> str:
    changed = counted(changed_since or 0, "source row")
    return (
        f". This may be old versions of rows updated after the cut-off ({changed} changed since). "
        "Add keys and the rows check to settle it"
    )


@dataclass
class _Difference:
    column: str
    text: str
    size: float  # relative to the source value, to list the worst columns first
    tolerated: bool
    amount: str | None


def _compare(kind: MetricKind, how: How, totals: Totals, key: MetricKey, spec: CheckSpec) -> _Difference | None:
    """How one metric differs, or None when both sides are identical."""
    source, target = totals.source[key], totals.target[key]
    if source == target or (_is_nan(source) and _is_nan(target)):
        return None
    name = key[0] or ""
    if source is None or target is None:
        side = "source" if source is None else "target"
        return _Difference(name, f"{kind} is NULL in {side}", math.inf, False, None)

    with localcontext() as context:
        context.prec = 100  # the default 28 digits would round decimal(38) values
        difference = target - source
        size = abs(float(difference)) / max(abs(float(source)), 1.0)
        amount, spoken = _amount(kind, how, difference)
    tolerated = kind in _AGGREGATES and (
        spec.tolerance.allows(source, target)
        or (how.family is Family.FLOAT and abs(difference) <= _float_allowance(totals.source, name))
    )
    return _Difference(name, f"{_SPOKEN.get(kind, kind)} differs by {spoken}", size, tolerated, amount)


def _is_nan(value: Any) -> bool:
    return isinstance(value, float) and math.isnan(value)


def _float_allowance(source: dict[MetricKey, Any], column: str) -> float:
    """Rounding noise that float sums are allowed. Infinities must not widen it."""
    values = (source.get((column, kind)) for kind in _AGGREGATES)
    finite = [abs(value) for value in values if value is not None and math.isfinite(value)]
    return _FLOAT_PRECISION * max(finite, default=0.0)


def _amount(kind: MetricKind, how: How, difference: Any) -> tuple[str, str]:
    """A difference as stored in a measure, and as said in a message."""
    if kind in ("min", "max") and how.family is Family.DATE:
        return f"{difference} days", duration(timedelta(days=difference))
    if kind in ("min", "max") and how.family in (Family.TIMESTAMP, Family.TIME):
        seconds = Decimal(difference).scaleb(-6).normalize()
        return f"{seconds:f} seconds", duration(timedelta(microseconds=difference))
    if isinstance(difference, float):
        return repr(difference), f"{abs(difference):,.6g}"
    if isinstance(difference, Decimal):
        return f"{difference:f}", f"{difference.copy_abs():,f}"
    return str(difference), f"{abs(difference):,}"


def _measure(
    pair: Pair,
    kind: MetricKind,
    totals: Totals,
    key: MetricKey,
    status: Status,
    found: _Difference | None,
    show_values: bool,
) -> Measure:
    # With a single value in the column, its sum is that value. Both sums are then hidden,
    # because the other one and the difference would give it back.
    single = kind == "sum" and 1 in (side[_ROWS] - side[pair.name, "nulls"] for side in (totals.source, totals.target))

    def text(value: Any) -> str | None:
        # A minimum or maximum is one row's value.
        if kind in ("min", "max") or single:
            return shown(value, pair.how, show_values)
        if value is None:
            return None
        return display(value, pair.how) if kind == "sum" and pair.how.family is not Family.BOOLEAN else str(value)

    return Measure(
        kind,
        status,
        column=pair.name,
        source_value=text(totals.source[key]),
        target_value=text(totals.target[key]),
        difference=found.amount if found else None,
    )


def _unknown_column(name: str) -> Measure:
    message = "it isn't a column on both sides that can be compared. Fix the name or remove it from columns"
    return Measure("column", Status.ERROR, column=name, message=message)


def _totals_message(chosen: Sequence[Pair], measures: Sequence[Measure], differences: list[_Difference]) -> str:
    failed = [found for found in differences if not found.tolerated]
    errors = [f"{m.column} ({m.message})" for m in measures if m.status is Status.ERROR]
    parts = []
    if failed:
        parts.append(_by_column(failed))
    if errors:
        parts.append(f"{counted(len(errors), 'column')} couldn't be checked: {listed(errors, '; ')}")
    if not parts:
        parts.append(f"Totals match in {counted(len(chosen), 'column')}")
    tolerated = [found for found in differences if found.tolerated]
    if tolerated:
        parts.append(f"Within tolerance: {_by_column(tolerated)}")
    return ". ".join(parts)


def _by_column(differences: list[_Difference]) -> str:
    columns: dict[str, list[_Difference]] = {}
    for found in differences:
        columns.setdefault(found.column, []).append(found)
    worst_first = sorted(columns, key=lambda column: -max(found.size for found in columns[column]))
    return listed([f"{column}: {', '.join(found.text for found in columns[column])}" for column in worst_first], "; ")
