"""The duplicates check: rows that repeat a key, or a whole row, more often in the target than in the source."""

from __future__ import annotations

import time
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any

from .checks import BOTH_EMPTY, Totals, both_sides, counted, extra_rows, listed, select_pairs, stale_hint
from .compare import decode, display
from .model import CheckResult, CheckSpec, Field, Measure, Mismatch, Pair, Side, Status, Window
from .reasons import shown
from .rows import whole


@dataclass(frozen=True)
class Repeats:
    """What repeats on one side. The checksum tells which keys do."""

    keys: int
    rows: int
    checksum: int

    @property
    def surplus(self) -> int:
        """The rows beyond the first of each key."""
        return self.rows - self.keys


@dataclass(frozen=True)
class _End:
    side: Side
    fields: list[Field]
    where: str | None


def check_duplicates(
    spec: CheckSpec,
    source: Side,
    target: Side,
    pairs: Sequence[Pair],
    keys: Sequence[Pair],
    window: Window,
    *,
    show_values: bool,
    show_keys: bool,
    sample: bool,
) -> tuple[CheckResult, list[Mismatch]]:
    """Whether the target repeats more than the source. `sample` also reads which keys do."""
    started = time.monotonic()
    named, unknown = select_pairs(pairs, spec.columns)
    if unknown:
        message = (
            f"columns names {listed(unknown)}, which can't be compared: every name must be a column on both sides "
            "with a comparable type. Fix the name or remove it"
        )
        return CheckResult("duplicates", Status.ERROR, message), []
    unique = named if spec.columns else list(keys) or named
    if not unique:
        return CheckResult("duplicates", Status.ERROR, "No columns can be compared, so no duplicates were counted"), []

    first = _End(source, [pair.source_field for pair in unique], window.before_source)
    second = _End(target, [pair.target_field for pair in unique], window.before_target)
    (source_sql, there), (target_sql, here) = both_sides(lambda: _read(first), lambda: _read(second))
    status, message = _verdict(spec, there, here, _basis(spec, unique, bool(keys)))
    mismatches: list[Mismatch] = []
    if sample and status is spec.severity and here.keys:
        whole_row = not (spec.columns or keys)
        mismatches = _sample(first, second, [] if whole_row else unique, keys, spec.sample, show_values, show_keys)
    measures = [
        _measure("repeated_rows", status, there.surplus, here.surplus),
        _measure("repeated_keys", status if there.keys != here.keys else Status.PASS, there.keys, here.keys),
    ]
    result = CheckResult(
        "duplicates",
        status,
        message,
        measures,
        source_sql=source_sql,
        target_sql=target_sql,
        seconds=time.monotonic() - started,
    )
    return result, mismatches


def settle(result: CheckResult, totals: Totals, changed_since: int | None) -> None:
    """Correct the outcome for empty tables, and for rows that changed after the cut-off."""
    if result.status is Status.PASS and not totals.source[None, "rows"] and not totals.target[None, "rows"]:
        result.status, result.message = Status.WARN, BOTH_EMPTY
        return
    extra = extra_rows(totals, changed_since)
    more = next((int(m.difference or 0) for m in result.measures if m.metric == "repeated_rows"), 0)
    if result.status is Status.FAIL and 0 < more <= extra:
        result.status = Status.WARN
        result.message += stale_hint(changed_since)


def _read(end: _End) -> tuple[str, Repeats]:
    sql = end.side.dialect.repeats_query(end.side.relation, end.fields, end.where)
    ((keys, rows, checksum),) = end.side.rows(sql)
    return sql, Repeats(int(keys), int(rows or 0), whole(checksum or 0))


def _measure(metric: str, status: Status, source: int, target: int) -> Measure:
    difference = str(target - source) if source != target else None
    return Measure(metric, status, source_value=str(source), target_value=str(target), difference=difference)


def _basis(spec: CheckSpec, unique: Sequence[Pair], keyed: bool) -> str:
    """What makes two rows the same."""
    return f"by {listed([pair.name for pair in unique])}" if spec.columns or keyed else "by the whole row"


def _verdict(spec: CheckSpec, source: Repeats, target: Repeats, by: str) -> tuple[Status, str]:
    if source == target:
        if not target.keys:
            return Status.PASS, f"No repeated rows, {by}"
        return Status.PASS, f"Source and target have the same {counted(target.surplus, 'repeated row')}, {by}"
    against = f"({target.surplus:,} against {source.surplus:,})"
    more = target.surplus - source.surplus
    if more > 0:
        rows = "row" if more == 1 else "rows"
        return spec.severity, f"Target has {more:,} more repeated {rows} than source {against}, {by}"
    if more < 0:
        # Fewer repeats can't be a duplicate made by the load, but the two sides aren't the same either.
        rows = "row" if more == -1 else "rows"
        return Status.WARN, f"Target has {-more:,} fewer repeated {rows} than source {against}, {by}"
    return spec.severity, f"Both sides have {counted(target.surplus, 'repeated row')}, {by}, but not the same ones"


def _sample(
    source: _End,
    target: _End,
    named: Sequence[Pair],
    keys: Sequence[Pair],
    size: int,
    show_values: bool,
    show_keys: bool,
) -> list[Mismatch]:
    """The keys that repeat most in the target, and more often than in the source."""
    fields = target.fields[: len(named)]
    dialect = target.side.dialect
    most = target.side.rows(
        dialect.most_repeated_query(target.side.relation, target.fields, fields, size, target.where)
    )
    if not most:
        return []
    hashes = [str(row[0]).lower() for row in most]
    counts = source.side.rows(
        source.side.dialect.repeat_counts_query(source.side.relation, source.fields, hashes, source.where)
    )
    there = {str(key).lower(): int(number) for key, number in counts}
    is_key = {pair.name for pair in keys}

    def text(pair: Pair, value: Any) -> str | None:
        found = decode(value, pair.how)
        return display(found, pair.how) if pair.name in is_key else shown(found, pair.how, show_values)

    found = []
    for key_hash, (_, number, *texts) in zip(hashes, most, strict=True):
        before = there.get(key_hash, 0)
        if int(number) <= before:
            continue
        names: dict[str, str | None] = {"key_hash": key_hash[:16]}
        if named and (show_keys or not any(pair.name in is_key for pair in named)):
            names = {pair.name: text(pair, value) for pair, value in zip(named, texts, strict=True)}
        reason = f"{counted(int(number), 'row')} in target, {before:,} in source"
        found.append(Mismatch("duplicate_in_target", names, reason=reason))
    return found
