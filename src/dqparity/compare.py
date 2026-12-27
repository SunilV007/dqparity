"""Pairs source and target columns, chooses how each pair is compared and decodes comparison text."""

from __future__ import annotations

import math
from collections.abc import Callable, Collection, Mapping, Sequence
from datetime import date, datetime, time, timedelta
from decimal import Decimal
from types import MappingProxyType
from typing import Any

from .model import Column, ColumnType, Family, How, Metric, Pair, Pairing

_DELTA_FORBIDDEN = str.maketrans({character: "_" for character in " ,;{}()\n\t="})
_TEXT_CONVERTS_TO = {Family.NUMBER, Family.FLOAT, Family.BOOLEAN, Family.TIMESTAMP}
_UTC_ZONES = {"UTC", "ETC/UTC"}
_NO_RENAMES: Mapping[str, str] = MappingProxyType({})

_EPOCH = datetime(1970, 1, 1)
_MICROSECONDS_PER_DAY = 86_400_000_000
_FLOAT_SPECIALS = {"0": 0.0, "NaN": math.nan, "Infinity": math.inf, "-Infinity": -math.inf}


def pair_columns(
    source: Sequence[Column],
    target: Sequence[Column],
    rename: Mapping[str, str] = _NO_RENAMES,
    ignore: Collection[str] = (),
    time_zone: str = "UTC",
) -> Pairing:
    """Match source columns with target columns and decide how to compare each pair."""
    matches = _match_names(source, target, rename)
    ignored = {name.casefold() for name in ignore}

    def is_ignored(column: Column) -> bool:
        return column.name.casefold() in ignored

    pairs: list[Pair] = []
    missing: list[Column] = []
    not_compared: list[tuple[str, str]] = []
    for index, column in enumerate(source):
        other = target[matches[index]] if index in matches else None
        if is_ignored(column) or (other is not None and is_ignored(other)):
            continue
        if other is None:
            missing.append(column)
            continue
        how = choose(column.type, other.type, time_zone)
        if isinstance(how, str):
            not_compared.append((column.name, how))
        else:
            pairs.append(Pair(column.name, column, other, how))
    matched = set(matches.values())
    extra = tuple(column for index, column in enumerate(target) if index not in matched and not is_ignored(column))
    return Pairing(tuple(pairs), tuple(missing), extra, tuple(not_compared))


def _match_names(source: Sequence[Column], target: Sequence[Column], rename: Mapping[str, str]) -> dict[int, int]:
    """Source position to target position. Each rule runs over all columns before the next, looser one."""
    renames = {old.casefold(): new for old, new in rename.items()}
    matches: dict[int, int] = {}
    free = set(range(len(target)))

    def match(wanted: Callable[[str], str | None], key: Callable[[str], str]) -> None:
        for index, column in enumerate(source):
            name = wanted(column.name)
            if index in matches or name is None:
                continue
            found = next((i for i in sorted(free) if key(target[i].name) == key(name)), None)
            if found is not None:
                matches[index] = found
                free.remove(found)

    def renamed(name: str) -> str | None:
        return renames.get(name.casefold())

    def unrenamed(name: str) -> str | None:
        return None if name.casefold() in renames else name

    def underscored(name: str) -> str | None:
        return None if name.casefold() in renames else name.translate(_DELTA_FORBIDDEN)

    match(renamed, str)
    match(renamed, str.casefold)
    match(unrenamed, str)
    match(unrenamed, str.casefold)
    match(underscored, str.casefold)
    return matches


def choose(source: ColumnType, target: ColumnType, time_zone: str = "UTC") -> How | str:
    """How to compare two types, or the reason they can't be compared."""
    family = _common_family(source, target)
    if family is None:
        other = next((kind for kind in (source, target) if kind.family is Family.OTHER), None)
        if other is not None:
            return f"{other.native} can't be compared"
        return f"{source.native} and {target.native} can't be compared"
    if family is Family.NUMBER:
        return How(family, scale=_number_scale(source, target))
    if family is Family.TEXT:
        return How(family, trim=source.fixed or target.fixed)
    if family is Family.TIMESTAMP:
        return _timestamp_how(source, target, time_zone)
    if family is Family.FLOAT:
        return How(family, six_digits=source.six_digits or target.six_digits)
    return How(family)


def _common_family(source: ColumnType, target: ColumnType) -> Family | None:
    families = {source.family, target.family}
    if len(families) == 1:
        return source.family if source.family is not Family.OTHER else None
    if families in ({Family.NUMBER, Family.BOOLEAN}, {Family.NUMBER, Family.FLOAT}):
        return Family.NUMBER
    # Text is read as a timestamp against a date, so that a time of day in it still shows.
    if families in ({Family.DATE, Family.TIMESTAMP}, {Family.DATE, Family.TEXT}):
        return Family.TIMESTAMP
    if families in ({Family.TIME, Family.TIMESTAMP}, {Family.TIME, Family.TEXT}):
        return Family.TIME
    if families == {Family.GUID, Family.TEXT}:
        return Family.GUID
    if Family.TEXT in families:
        (converted,) = families - {Family.TEXT}
        return converted if converted in _TEXT_CONVERTS_TO else None
    return None


def _number_scale(source: ColumnType, target: ColumnType) -> int:
    kinds = (source, target)
    scale = max(kind.scale for kind in kinds if kind.family is Family.NUMBER)
    if any(kind.family in (Family.FLOAT, Family.TEXT) for kind in kinds):
        scale = max(scale, 6)
    whole_max = max(kind.whole_max or 0 for kind in kinds)
    whole_digits = len(str(whole_max)) if whole_max else 0
    return max(0, min(scale, 38 - whole_digits))


def _timestamp_how(source: ColumnType, target: ColumnType, time_zone: str) -> How | str:
    instants = [kind for kind in (source, target) if kind.family is Family.TIMESTAMP and kind.instant]
    # Text can hold either kind, so the dialects need the zone to read an offset at its end.
    text = Family.TEXT in (source.family, target.family)
    if len(instants) == 2 or not (instants or text) or time_zone.upper() in _UTC_ZONES:
        return How(Family.TIMESTAMP)
    if instants and instants[0].utc_only:
        if text:
            # The engine can't move an instant to the zone, so both are compared in UTC. Text without an offset is a
            # reading in the zone, and taking it for UTC could make different moments look equal.
            return How(Family.TIMESTAMP, needs_offset=True)
        return (
            f"{instants[0].native} can only be read in UTC, so it can't be compared with a date-time without an "
            f"offset in {time_zone}. Leave time_zone out if that date-time is in UTC"
        )
    return How(Family.TIMESTAMP, time_zone=time_zone)


def decode(text: str | None, how: How) -> Any:
    """Turn comparison text back into a Python value.

    A value the engine couldn't convert (`?` and the original) and a date Python can't hold stay as text.
    """
    if text is None:
        return None
    if text.startswith("?") and how.family not in (Family.TEXT, Family.GUID):
        return text[1:]
    match how.family:
        case Family.NUMBER:
            return Decimal(text)
        case Family.BOOLEAN:
            return text == "1"
        case Family.FLOAT:
            return _decode_float(text)
        case Family.DATE | Family.TIMESTAMP | Family.TIME:
            value = _from_units(int(text), how.family)
            return text if value is None else value
        case Family.BINARY:
            return bytes.fromhex(text)
        case _:
            return text


def _decode_float(text: str) -> float:
    if text in _FLOAT_SPECIALS:
        return _FLOAT_SPECIALS[text]
    exponent, mantissa = text.split(":")
    return math.ldexp(int(mantissa), int(exponent) - 52)


def _from_units(number: int, family: Family) -> date | time | None:
    """Epoch days, epoch microseconds or microseconds since midnight; None when Python can't hold it."""
    try:
        if family is Family.DATE:
            return _EPOCH.date() + timedelta(days=number)
        if family is Family.TIMESTAMP:
            return _EPOCH + timedelta(microseconds=number)
    except OverflowError:
        return None
    if 0 <= number < _MICROSECONDS_PER_DAY:
        return (_EPOCH + timedelta(microseconds=number)).time()
    return None


def display(value: Any, how: How) -> str | None:
    """Readable text for a decoded value or a normalised metric value."""
    match value:
        case None:
            return None
        case bool():
            return "true" if value else "false"
        case int() if how.family in (Family.DATE, Family.TIMESTAMP, Family.TIME):
            converted = _from_units(value, how.family)
            return str(value) if converted is None else display(converted, how)
        case Decimal():
            return f"{value:f}"
        case datetime():
            return value.isoformat(sep=" ")
        case date() | time():
            return value.isoformat()
        case bytes() | bytearray():
            return "0x" + value.hex().upper()
        case _:
            return str(value)


def normalise(value: Any, metric: Metric) -> Any:
    """A driver's raw aggregate as int, Decimal, float or None, so both sides compare equal."""
    if value is None:
        return None
    if metric.kind in ("rows", "nulls", "length") or metric.field is None:
        return int(value)
    match metric.field.how.family:
        case Family.NUMBER:
            return Decimal(str(value))
        case Family.FLOAT:
            return float(value)
        case _:
            return int(value)
