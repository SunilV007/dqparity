"""Exact row matching: compare bucket checksums, then row hashes, then the values of a few differing rows."""

from __future__ import annotations

import math
import time
from collections import Counter
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field, replace
from decimal import Decimal
from itertools import zip_longest
from typing import Any, Literal, TypeVar

from .checks import BOTH_EMPTY, both_sides, counted, listed, select_pairs
from .compare import decode, display
from .model import CheckResult, CheckSpec, Family, Field, Mismatch, Pair, Side, Status, Tolerance, Window
from .reasons import reason, shown, summary

Kind = Literal["missing_in_target", "extra_in_target", "different", "duplicate_in_target"]

_KINDS: dict[Kind, str] = {
    "missing_in_target": "missing in target",
    "extra_in_target": "extra in target",
    "duplicate_in_target": "duplicated in target",
    "different": "changed",
}
# How a cause starts when the target holds another row than it should, so that comparing the values says nothing.
ANOTHER_ROW = "should have been"
# How the cause of a wrong total starts.
WRONG_TOTAL = ("includes ", "leaves out ")
_ROWS_PER_BUCKET = 1000
_MOST_BUCKETS = 65536

Buckets = dict[int, tuple[int, int]]  # bucket -> (rows, checksum)
Texts = tuple[str | None, ...]
_Read = TypeVar("_Read")
# What a transformation says about the rows under one key: their difference, its hash, and both sides' texts.
Cause = Callable[[Kind, str, list[Texts], list[Texts]], str | None]
Causes = Callable[[Sequence[Field], Sequence[Field], Sequence[str]], Cause]
# Rows that are read back to see whether their numbers are close enough.
_MOST_NEAR = 20_000
_NEAR_AT_ONCE = 1000
# Adding floats in another order changes their last digits.
_FLOAT_NOISE = Tolerance(percent=Decimal("0.0000001"))


@dataclass
class RowsOutcome:
    """What the rows check found."""

    result: CheckResult
    mismatches: list[Mismatch]
    different: int
    in_flight: int
    partial: bool
    kinds: dict[Kind, int] = field(default_factory=dict)  # how many rows differ in each way
    near: int = 0  # rows whose numbers are off by no more than allowed


@dataclass
class _KeyRows:
    """One side's row hashes for one key, split by the cut-off."""

    inside: Counter[str] = field(default_factory=Counter)
    outside: Counter[str] = field(default_factory=Counter)


@dataclass(frozen=True)
class _KeyDifference:
    key_hash: str
    kind: Kind
    rows: int


@dataclass
class _Comparison:
    """Everything learned from the hashes, ready to be turned into a verdict."""

    source_rows: int
    keys: list[_KeyDifference] = field(default_factory=list)
    in_flight: int = 0
    near: int = 0
    buckets_read: int = 0
    buckets_differing: int = 0

    @property
    def different(self) -> int:
        return sum(key.rows for key in self.keys)

    @property
    def kinds(self) -> dict[Kind, int]:
        found: Counter[Kind] = Counter()
        for key in self.keys:
            found[key.kind] += key.rows
        return dict(found)

    @property
    def partial(self) -> bool:
        return self.buckets_read < self.buckets_differing


@dataclass(frozen=True)
class _End:
    """One side, with the fields that identify and make up a row there."""

    side: Side
    keys: list[Field]
    fields: list[Field]
    before: str | None


@dataclass(frozen=True)
class _Tables:
    source: _End
    target: _End
    keys: Sequence[Pair]
    fields: Sequence[Pair]

    def read(self, job: Callable[[_End], _Read]) -> tuple[_Read, _Read]:
        """Run the same job on the source and the target at once."""
        return both_sides(lambda: job(self.source), lambda: job(self.target))


def check_rows(
    spec: CheckSpec,
    source: Side,
    target: Side,
    pairs: Sequence[Pair],
    keys: Sequence[Pair],
    window: Window,
    row_counts: tuple[int, int],
    *,
    show_values: bool,
    show_keys: bool,
    causes: Causes | None = None,
    near: Tolerance | None = None,
) -> RowsOutcome:
    """Find the rows that are missing, extra, duplicated or changed.

    `causes` finds out why rows of a transformed table differ. With `near`, numbers may be off by that much.
    """
    started = time.monotonic()
    chosen, unknown = select_pairs(pairs, spec.columns)
    # The keys are part of every row, so that they can be read back and a row is never empty.
    fields = list({pair.name: pair for pair in (*keys, *chosen)}.values())
    if unknown or not fields:
        return _not_run(spec, unknown)

    tables = _Tables(
        _End(source, [p.source_field for p in keys], [p.source_field for p in fields], window.before_source),
        _End(target, [p.target_field for p in keys], [p.target_field for p in fields], window.before_target),
        keys,
        fields,
    )
    buckets = _bucket_count(row_counts)
    (source_sql, source_buckets), (target_sql, target_buckets) = tables.read(lambda end: _read_buckets(end, buckets))
    comparison = _compare(tables, buckets, source_buckets, target_buckets, spec.max_rows)
    if near is not None:
        _leave_near_out(tables, comparison, near)
    sampled = _sample(comparison.keys, spec.sample)
    mismatches = _mismatches(tables, sampled, spec.sample, show_values, show_keys, causes)
    status, message = _verdict(spec, comparison, len(fields), bool(keys), mismatches)
    result = CheckResult(
        "rows",
        status,
        message,
        tolerance=str(spec.tolerance),
        source_sql=source_sql,
        target_sql=target_sql,
        seconds=time.monotonic() - started,
    )
    return RowsOutcome(
        result,
        mismatches,
        comparison.different,
        comparison.in_flight,
        comparison.partial,
        comparison.kinds,
        comparison.near,
    )


def _not_run(spec: CheckSpec, unknown: list[str]) -> RowsOutcome:
    if unknown:
        message = (
            f"columns names {listed(unknown)}, which can't be compared: every name must be a column on both sides "
            "with a comparable type. Fix the name or remove it"
        )
    else:
        message = "No columns can be compared, so no rows were matched"
    result = CheckResult("rows", Status.ERROR, message, tolerance=str(spec.tolerance))
    return RowsOutcome(result, [], 0, 0, False)


# Queries


def _bucket_count(row_counts: tuple[int, int]) -> int:
    return min(_MOST_BUCKETS, max(1, math.ceil(max(row_counts) / _ROWS_PER_BUCKET)))


def _read_buckets(end: _End, buckets: int) -> tuple[str, Buckets]:
    sql = end.side.dialect.buckets_query(end.side.relation, end.keys, end.fields, buckets, end.before)
    return sql, {int(bucket): (int(rows), whole(checksum)) for bucket, rows, checksum in end.side.rows(sql)}


def whole(value: Any) -> int:
    """A checksum as an exact number. A float has already lost digits, so it can't be trusted."""
    if isinstance(value, float):
        raise TypeError("The driver returned a checksum as a float, which isn't exact.")
    return int(Decimal(str(value)))


def _read_hashes(end: _End, buckets: int, chosen: Sequence[int]) -> dict[str, _KeyRows]:
    sql = end.side.dialect.hashes_query(end.side.relation, end.keys, end.fields, buckets, chosen, end.before)
    found: dict[str, _KeyRows] = {}
    for key_hash, row_hash, in_window in end.side.rows(sql):
        rows = found.setdefault(key_hash.lower(), _KeyRows())
        (rows.inside if int(in_window) else rows.outside)[row_hash.lower()] += 1
    return found


def _read_values(end: _End, key_hashes: Sequence[str]) -> dict[str, list[Texts]]:
    sql = end.side.dialect.values_query(end.side.relation, end.keys, end.fields, key_hashes)
    found: dict[str, list[Texts]] = {}
    for key_hash, *texts in end.side.rows(sql):
        found.setdefault(key_hash.lower(), []).append(tuple(texts))
    return found


# Deciding


def _compare(tables: _Tables, buckets: int, source: Buckets, target: Buckets, max_rows: int) -> _Comparison:
    comparison = _Comparison(source_rows=sum(rows for rows, _ in source.values()))
    differing = sorted(bucket for bucket in source.keys() | target.keys() if source.get(bucket) != target.get(bucket))
    if not differing:
        return comparison
    chosen = _choose_buckets(differing, source, target, max_rows)
    comparison.buckets_differing, comparison.buckets_read = len(differing), len(chosen)

    source_keys, target_keys = tables.read(lambda end: _read_hashes(end, buckets, chosen))
    for key_hash in sorted(source_keys.keys() | target_keys.keys()):
        difference, in_flight = _classify(
            key_hash, source_keys.get(key_hash, _KeyRows()), target_keys.get(key_hash, _KeyRows())
        )
        comparison.in_flight += in_flight
        if difference:
            comparison.keys.append(difference)
    return comparison


def _leave_near_out(tables: _Tables, comparison: _Comparison, allowed: Tolerance) -> None:
    """Take out the rows that only differ in numbers, by no more than allowed."""
    changed = [key.key_hash for key in comparison.keys if key.kind == "different" and key.rows == 1][:_MOST_NEAR]
    close: set[str] = set()
    for start in range(0, len(changed), _NEAR_AT_ONCE):
        chosen = changed[start : start + _NEAR_AT_ONCE]
        source, target = tables.read(lambda end, chosen=chosen: _read_values(end, chosen))  # type: ignore[misc]
        for key_hash in chosen:
            first, second = source.get(key_hash, []), target.get(key_hash, [])
            if len(first) == len(second) == 1 and all(
                _is_near(pair, before, after, allowed)
                for pair, before, after in zip(tables.fields, first[0], second[0], strict=True)
            ):
                close.add(key_hash)
    comparison.keys = [key for key in comparison.keys if key.key_hash not in close]
    comparison.near = len(close)


def _is_near(pair: Pair, before: str | None, after: str | None, allowed: Tolerance) -> bool:
    if before == after:
        return True
    if pair.how.family not in (Family.NUMBER, Family.FLOAT):
        return False
    first, second = decode(before, pair.how), decode(after, pair.how)
    if not all(isinstance(value, int | float | Decimal) for value in (first, second)):
        return False
    return allowed.allows(first, second) or (pair.how.family is Family.FLOAT and _FLOAT_NOISE.allows(first, second))


def _choose_buckets(differing: Sequence[int], source: Buckets, target: Buckets, max_rows: int) -> list[int]:
    """The first differing buckets whose rows fit in `max_rows` on each side, and always at least one."""
    chosen: list[int] = []
    source_rows = target_rows = 0
    for bucket in differing:
        source_rows += source.get(bucket, (0, 0))[0]
        target_rows += target.get(bucket, (0, 0))[0]
        if chosen and max(source_rows, target_rows) > max_rows:
            break
        chosen.append(bucket)
    return chosen


def _classify(key_hash: str, source: _KeyRows, target: _KeyRows) -> tuple[_KeyDifference | None, int]:
    """The real difference under one key, if any, and the number of its rows that are in flight."""
    if source.inside == target.inside:
        return None, 0
    only_source = (source.inside - target.inside).total()
    only_target = (target.inside - source.inside).total()
    affected = max(only_source, only_target)
    # A row that changed after the cut-off accounts for one unmatched row on the other side, not for any number
    # of them. Keys that aren't unique, such as NULL, would otherwise hide every difference they share.
    real = max(0, only_source - target.outside.total(), only_target - source.outside.total())
    if not real:
        return None, affected
    return _KeyDifference(key_hash, _kind(source.inside, target.inside), real), affected - real


def _kind(source: Counter[str], target: Counter[str]) -> Kind:
    if not target:
        return "missing_in_target"
    if not source:
        return "extra_in_target"
    if target.total() > source.total() and source.keys() <= target.keys():
        return "duplicate_in_target"
    if target.total() < source.total():
        return "missing_in_target"
    return "different"


def _sample(differences: Sequence[_KeyDifference], size: int) -> list[_KeyDifference]:
    """Up to `size` keys, taking the kinds in turn so that each of them is seen."""
    order = list(_KINDS)
    by_kind = [[found for found in differences if found.kind == kind] for kind in order]
    in_turn = [found for turn in zip_longest(*by_kind) for found in turn if found is not None]
    return sorted(in_turn[:size], key=lambda found: order.index(found.kind))


# Describing


def _mismatches(
    tables: _Tables,
    sampled: Sequence[_KeyDifference],
    size: int,
    show_values: bool,
    show_keys: bool,
    causes: Causes | None = None,
) -> list[Mismatch]:
    if not sampled:
        return []
    key_hashes = [found.key_hash for found in sampled]
    source_values, target_values = tables.read(lambda end: _read_values(end, key_hashes))
    cause = causes(tables.source.keys, tables.source.fields, key_hashes) if causes else None
    mismatches: list[Mismatch] = []
    for found in sampled:
        source = source_values.get(found.key_hash, [])
        target = target_values.get(found.key_hash, [])
        keys = _key_values(tables, found.key_hash, source or target, show_keys)
        why = cause(found.kind, found.key_hash, source, target) if cause else None
        if found.kind == "different" and not (why and why.startswith(ANOTHER_ROW)):
            changed = _changed_values(tables, keys, source, target, size, show_values)
            mismatches += [replace(item, reason=f"{item.reason}: {why}") for item in changed] if why else changed
        elif why:
            mismatches.append(Mismatch(found.kind, keys, reason=why))
        else:
            mismatches.append(Mismatch(found.kind, keys))
    return mismatches


def _key_values(tables: _Tables, key_hash: str, rows: list[Texts], show_keys: bool) -> dict[str, str | None]:
    if not (show_keys and tables.keys and rows):
        return {"key_hash": key_hash[:16]}
    # The keys are the first fields of every row.
    return {
        pair.name: display(decode(text, pair.how), pair.how) for pair, text in zip(tables.keys, rows[0], strict=False)
    }


def _changed_values(
    tables: _Tables,
    keys: dict[str, str | None],
    source: list[Texts],
    target: list[Texts],
    size: int,
    show_values: bool,
) -> list[Mismatch]:
    """One mismatch per column that differs between the rows under one key."""
    only_source = list((Counter(source) - Counter(target)).elements())
    only_target = list((Counter(target) - Counter(source)).elements())
    key_names = {pair.name for pair in tables.keys}
    mismatches = []
    for row in only_source[:size]:
        if not only_target:
            break
        other = max(only_target, key=lambda candidate: sum(a == b for a, b in zip(row, candidate, strict=True)))
        only_target.remove(other)
        for pair, before, after in zip(tables.fields, row, other, strict=True):
            if before == after or pair.name in key_names:
                continue
            first, second = decode(before, pair.how), decode(after, pair.how)
            mismatches.append(
                Mismatch(
                    "different",
                    keys,
                    column=pair.name,
                    source_value=shown(first, pair.how, show_values),
                    target_value=shown(second, pair.how, show_values),
                    reason=reason(first, second, pair.how, pair.target.type, pair.source.type),
                )
            )
    return mismatches or [Mismatch("different", keys, reason="changed while being read")]


def _verdict(
    spec: CheckSpec, found: _Comparison, columns: int, has_keys: bool, mismatches: Sequence[Mismatch]
) -> tuple[Status, str]:
    left_out = unread = ""
    if found.in_flight:
        verb = "was" if found.in_flight == 1 else "were"
        left_out = f"{counted(found.in_flight, 'row')} {verb} left out because of changes after the cut-off"
    if found.partial:
        unread = (
            f"Only {found.buckets_read:,} of {found.buckets_differing:,} differing groups of rows were read; "
            "raise max_rows to compare the rest"
        )

    if found.different:
        within = spec.tolerance.allows(found.source_rows, found.source_rows + found.different)
        status = spec.severity
        if within:
            # Unread groups could hold any number of differences, so a partial result can't be within tolerance.
            status = Status.ERROR if found.partial else Status.PASS
        parts = [_differences(found, mismatches)]
        if within:
            so_far = " so far" if found.partial else ""
            parts[0] += f", within the tolerance of {spec.tolerance}{so_far}"
        if not has_keys:
            parts.append(
                "Without keys a changed row shows as one missing and one extra; add keys to see which columns changed"
            )
        parts += [*_column_summaries(mismatches), unread, left_out]
    elif found.partial:
        status = Status.ERROR
        parts = ["Couldn't tell whether the rows match", unread, left_out]
    elif found.near:
        status = Status.PASS
        verb = "is" if found.near == 1 else "are"
        close = f"numbers of {counted(found.near, 'row')} {verb} off by no more than allowed"
        parts = [f"No differences in {counted(columns, 'column')}: {close}", left_out]
    elif found.in_flight:
        status = Status.PASS
        parts = [f"No differences in {counted(columns, 'column')}", left_out]
    elif found.buckets_differing:
        status = Status.WARN
        parts = ["The data changed between two reads, so no difference could be pinned down. Run the check again"]
    elif found.source_rows:
        status = Status.PASS
        parts = [_all_match(found.source_rows, columns)]
    else:
        status = Status.WARN
        parts = [BOTH_EMPTY]
    return status, ". ".join(part for part in parts if part)


def _all_match(rows: int, columns: int) -> str:
    verb = "matches" if rows == 1 else "match"
    return f"{counted(rows, 'row')} {verb} in {counted(columns, 'column')}"


def _differences(found: _Comparison, mismatches: Sequence[Mismatch]) -> str:
    changed = list(dict.fromkeys(m.column for m in mismatches if m.column))
    counts = []
    for kind, label in _KINDS.items():
        number = sum(key.rows for key in found.keys if key.kind == kind)
        if not number:
            continue
        text = f"{number:,} {label}"
        if kind == "different" and changed:
            text += f" ({listed(changed)})"
        counts.append(text)
    start = "At least " if found.partial else ""
    verb = "differs" if found.different == 1 else "differ"
    return f"{start}{counted(found.different, 'row')} {verb}: {', '.join(counts)}"


def _column_summaries(mismatches: Sequence[Mismatch]) -> list[str]:
    reasons: dict[str, list[str]] = {}
    for mismatch in mismatches:
        if mismatch.column and mismatch.reason:
            reasons.setdefault(mismatch.column, []).append(mismatch.reason)
    whole_rows = Counter(m.reason for m in mismatches if m.reason and not m.column)
    said = [
        f"{counted(number, 'sampled row')} {reason}"
        for reason, number in whole_rows.most_common(3)
        if reason.startswith((ANOTHER_ROW, "came from", "found no match", "probably came"))
    ]
    # The cause of a wrong total stands behind the difference, which is another one in each group.
    totals = {(tuple(m.keys.items()), m.reason.partition(": ")[2]) for m in mismatches if m.column and m.reason}
    said += [
        f"In {counted(number, 'sampled row')} the table {cause}"
        for cause, number in Counter(cause for _, cause in totals).most_common(3)
        if cause.startswith(WRONG_TOTAL)
    ]
    return said + [text for column, found in reasons.items() if (text := summary(column, found))]
