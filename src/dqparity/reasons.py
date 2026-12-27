"""Says why two values probably differ, and describes values without giving them away."""

from __future__ import annotations

import math
import re
import unicodedata
from collections.abc import Sequence
from datetime import date, datetime, time, timedelta
from decimal import ROUND_DOWN, ROUND_HALF_EVEN, ROUND_HALF_UP, Decimal, localcontext
from typing import Any

from .compare import display
from .model import ColumnType, Family, How

DIFFERS = "differs"

_LONGEST_SHIFT = timedelta(hours=14)
_SHIFT_STEP = timedelta(minutes=15)
_LOST_MARKS = "?\ufffd"

_MASKS = {
    Family.NUMBER: "number",
    Family.FLOAT: "number",
    Family.BOOLEAN: "true or false",
    Family.DATE: "date",
    Family.TIMESTAMP: "date and time",
    Family.TIME: "time",
    Family.GUID: "GUID",
    Family.OTHER: "value",
}

# What a text that failed to convert was supposed to be.
_READ_AS = {
    Family.NUMBER: "a number",
    Family.FLOAT: "a number",
    Family.BOOLEAN: "true or false",
    Family.DATE: "a date",
    Family.TIMESTAMP: "a date and time",
    Family.TIME: "a time",
}

# How a reason reads after "all 5 sampled rows". Reasons that aren't listed read well as they are.
_AFTER_ROWS = {
    "letter case differs": "differ in letter case",
    "spaces differ": "differ in spaces",
    "special characters lost": "lost special characters",
    "same letters, different Unicode form": "have the same letters in a different Unicode form",
    "sign reversed": "have the sign reversed",
    "time of day lost": "lost the time of day",
    "fractions of a second lost": "lost fractions of a second",
}


def shown(value: Any, how: How, show_values: bool) -> str | None:
    """A value as it appears in results: itself, or a description that gives nothing away."""
    # NULL gives nothing away, and stays a real NULL in the results tables.
    if show_values or value is None:
        return display(value, how)
    if _is_unreadable(value, how):
        return f"unreadable text, {_counted(len(value), 'character')}"
    if how.family is Family.TEXT:
        return f"text, {_counted(len(value), 'character')}"
    if how.family is Family.BINARY:
        return f"binary, {_counted(len(value), 'byte')}"
    return _MASKS[how.family]


def reason(
    source: Any, target: Any, how: How, target_type: ColumnType | None = None, source_type: ColumnType | None = None
) -> str:
    """The likely cause of two decoded values differing, or failing that by how much. Never quotes a value."""
    if target == "":
        return "NULL in source, empty text in target" if source is None else "empty text in target"
    if source == "":
        return "empty text in source, NULL in target" if target is None else "empty text in source"
    if _is_unreadable(source, how) or _is_unreadable(target, how):
        return f"can't be read as {_READ_AS[how.family]}"
    if target is None:
        return "NULL in target"
    if source is None:
        return "NULL in source"
    if isinstance(source, str) and isinstance(target, str):
        return _text_reason(source, target)
    if isinstance(source, bool) or isinstance(target, bool):
        return DIFFERS
    if isinstance(source, int | float | Decimal) and isinstance(target, int | float | Decimal):
        # Between two possible values, saying by how much would say what both are.
        if any(kind and kind.family is Family.BOOLEAN for kind in (source_type, target_type)):
            return DIFFERS
        scale = target_type.scale if target_type and target_type.family is Family.NUMBER else None
        return _number_reason(source, target, scale)
    if isinstance(source, datetime) and isinstance(target, datetime):
        return _moment_reason(source, target)
    if isinstance(source, date) and isinstance(target, date):
        return _later_or_earlier(target - source)
    if isinstance(source, time) and isinstance(target, time):
        day = date(2000, 1, 1)
        first, second = datetime.combine(day, source), datetime.combine(day, target)
        return "fractions of a second lost" if _fraction_lost(first, second) else _later_or_earlier(second - first)
    return DIFFERS


def duration(length: timedelta) -> str:
    """The two largest units of a length of time, such as "81 days 3 hours" or "2.5 seconds"."""
    rest = abs(length) // timedelta(microseconds=1)
    parts = []
    for unit, size in (("day", 86_400_000_000), ("hour", 3_600_000_000), ("minute", 60_000_000)):
        number, rest = divmod(rest, size)
        if number:
            parts.append(_counted(number, unit))
    if rest:
        seconds = Decimal(rest).scaleb(-6).normalize()
        parts.append(f"{seconds:f} {'second' if seconds == 1 else 'seconds'}")
    return " ".join(parts[:2])


def summary(column: str, reasons: Sequence[str]) -> str | None:
    """A sentence about a column when one known reason explains every sampled difference in it."""
    if not reasons or len(set(reasons)) != 1 or reasons[0] == DIFFERS:
        return None
    phrase = _AFTER_ROWS.get(reasons[0], reasons[0])
    # Such as "are 5.00 higher in target" and "are NULL in source".
    if phrase.endswith((" in target", " in source")):
        phrase = f"are {phrase}"
    if len(reasons) > 1:
        return f"{column}: all {len(reasons):,} sampled rows {phrase}"
    singular = phrase.replace("differ in", "differs in").replace("have ", "has ").replace("are ", "is ")
    return f"{column}: the 1 sampled row {singular}"


def _is_unreadable(value: Any, how: How) -> bool:
    """Whether a decoded value is the original text of a failed conversion."""
    return isinstance(value, str) and how.family not in (Family.TEXT, Family.GUID)


def _counted(number: int, noun: str) -> str:
    return f"{number:,} {noun if number == 1 else noun + 's'}"


def _text_reason(source: str, target: str) -> str:
    if "".join(source.split()) == "".join(target.split()):
        return "spaces differ"
    if source.startswith(target):
        return f"cut off after {_counted(len(target), 'character')}"
    if source.casefold() == target.casefold():
        return "letter case differs"
    if unicodedata.normalize("NFC", source) == unicodedata.normalize("NFC", target):
        return "same letters, different Unicode form"
    if _special_characters_lost(source, target):
        return "special characters lost"
    return DIFFERS


def _special_characters_lost(source: str, target: str) -> bool:
    """Whether the target is the source with non-ASCII characters turned into `?` or U+FFFD."""
    if not any(mark in target for mark in _LOST_MARKS):
        return False
    kept = {char for char in target if not char.isascii() and char != "\ufffd"}
    # One lost character can become several marks, so runs are compared rather than single characters.
    gone = "".join("?" if not (char.isascii() or char in kept) else char for char in source)
    return re.sub(r"\?+", "?", gone) == re.sub(r"[?\ufffd]+", "?", target)


def _number_reason(source: int | float | Decimal, target: int | float | Decimal, scale: int | None) -> str:
    """`scale` is the number of decimals the target column keeps, when it is a decimal or whole number."""
    if not (math.isfinite(source) and math.isfinite(target)):
        return DIFFERS
    with localcontext() as context:
        context.prec = 100
        first, second = Decimal(str(source)), Decimal(str(target))
        difference = second - first
        if not difference:
            return DIFFERS
        if second == -first:
            return "sign reversed"
        # Without a scale, a zero says nothing about how many decimals were meant to be kept.
        decimals = _decimals(second) if scale is None else scale
        if _decimals(first) > decimals and (second or scale is not None):
            step = Decimal(1).scaleb(-decimals)
            kept = f"{decimals} {'decimal' if decimals == 1 else 'decimals'}"
            if second in (first.quantize(step, ROUND_HALF_UP), first.quantize(step, ROUND_HALF_EVEN)):
                return f"rounded to {kept}"
            if second == first.quantize(step, ROUND_DOWN):
                return f"cut to {kept}"
        if not second:
            return "0 in target"
        # Against a zero, the difference would be the other value itself.
        if not first:
            return "0 in source"
        if isinstance(source, float) or isinstance(target, float):
            amount = f"{float(abs(difference)):,.6g}"
        else:
            amount = f"{difference.copy_abs():,f}"
    return f"{amount} {'higher' if difference > 0 else 'lower'} in target"


def _decimals(value: Decimal) -> int:
    return max(0, -int(value.normalize().as_tuple().exponent))


def _moment_reason(source: datetime, target: datetime) -> str:
    difference = target - source
    if target.date() == source.date() and target.time() == time() and source.time() != time():
        return "time of day lost"
    if difference and not difference % _SHIFT_STEP and abs(difference) <= _LONGEST_SHIFT:
        minutes = int(abs(difference).total_seconds()) // 60
        sign = "-" if difference < timedelta() else "+"
        return f"shifted by {sign}{minutes // 60:02d}:{minutes % 60:02d}"
    if _fraction_lost(source, target):
        return "fractions of a second lost"
    return _later_or_earlier(difference)


def _fraction_lost(source: datetime, target: datetime) -> bool:
    if not source.microsecond or source == target:
        return False
    if not target.microsecond and abs(target - source) < timedelta(seconds=1):
        return True
    steps = (10**power for power in range(1, 6))
    return any(target == source.replace(microsecond=source.microsecond // step * step) for step in steps)


def _later_or_earlier(difference: timedelta) -> str:
    if not difference:
        return DIFFERS
    return f"{duration(difference)} {'later' if difference > timedelta() else 'earlier'} in target"
