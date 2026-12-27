"""What both engines have to produce, worked out in plain Python from the stored values.

`value` is what the column holds: a str for a text column, a float for a float column, and so on.
It shares no code with the dialects.
"""

from __future__ import annotations

import hashlib
import math
import re
from collections.abc import Iterable, Sequence
from datetime import UTC, date, datetime, time, timedelta
from decimal import ROUND_HALF_UP, Context, Decimal
from typing import Any
from zoneinfo import ZoneInfo

from dqparity.model import Encoding, Family, How

NULL = "\ufffe"
SEPARATOR = "\uffff"

_DECIMAL = re.compile(r" *[+-]?(\d+(\.\d*)?|\.\d+) *")
_FLOAT = re.compile(r" *[+-]?(\d+(\.\d*)?|\.\d+)([eE][+-]?\d+)? *")
_DATE = r"[0-9]{4}-[0-9]{2}-[0-9]{2}"
_SECONDS = r":[0-9]{2}(?:\.[0-9]{1,7})?"
_TIME = rf"[0-9]{{2}}:[0-9]{{2}}(?:{_SECONDS})?"
_CLOCK = re.compile(rf" *({_DATE}(?:[ T]{_TIME})?) *")
_INSTANT = re.compile(rf" *({_DATE}[ T][0-9]{{2}}:[0-9]{{2}}{_SECONDS}) *(?:Z|([+-])([0-9]{{2}}):?([0-9]{{2}})) *")
_TIME_OF_DAY = re.compile(rf" *({_TIME}) *")
_TRUE = {"1", "t", "true", "y", "yes"}
_FALSE = {"0", "f", "false", "n", "no"}
_WIDE = Context(prec=400, rounding=ROUND_HALF_UP)


def comparison_text(value: Any, how: How) -> str | None:
    """The text both engines must give for a stored value."""
    if value is None:
        return None
    text = _converted(value, how)
    if text is not None:
        return text
    return "?" + (float_bits(value) if isinstance(value, float) else value)


def _converted(value: Any, how: How) -> str | None:
    """None when the value can't be converted."""
    match how.family:
        case Family.NUMBER:
            return _number(value, how.scale)
        case Family.BOOLEAN:
            return _boolean(value)
        case Family.DATE:
            return str((value - date(1970, 1, 1)).days)
        case Family.TIMESTAMP:
            if how.needs_offset and isinstance(value, str):
                found = _from_text(value)
                if found is None or found.tzinfo is None:
                    return None
            moment = _moment(value, how.time_zone)
            return None if moment is None else str((moment - datetime(1970, 1, 1)) // timedelta(microseconds=1))
        case Family.TIME:
            clock = _time_of_day(value)
            if clock is None:
                return None
            seconds = clock.hour * 3600 + clock.minute * 60 + clock.second
            return str(seconds * 1_000_000 + clock.microsecond)
        case Family.TEXT:
            return value.rstrip(" ") if how.trim else value
        case Family.GUID:
            return str(value).lower().rstrip(" ")
        case Family.BINARY:
            return value.hex().upper()
        case Family.FLOAT:
            if isinstance(value, str):
                if not _FLOAT.fullmatch(value):
                    return None
                value = float(value)
            return float_bits(float(f"{value:.5e}") if how.six_digits else value)
    raise ValueError(how.family)


def _number(value: Any, scale: int) -> str | None:
    if isinstance(value, str):
        if not _DECIMAL.fullmatch(value):
            return None
        exact = Decimal(value.strip(" "))
    elif isinstance(value, float):
        if not math.isfinite(value):
            return None
        exact = Decimal(repr(value))  # the shortest decimal that reads back as it
    else:
        exact = Decimal(value)
    rounded = exact.quantize(Decimal(1).scaleb(-scale), context=_WIDE)
    # copy_abs, because abs() would round to the default 28 digits
    if rounded.copy_abs() >= Decimal(10) ** (38 - scale):
        return None
    return f"{rounded.copy_abs() if rounded == 0 else rounded:f}"


def _boolean(value: Any) -> str | None:
    if not isinstance(value, str):
        return str(int(value))
    word = value.strip(" ").lower()
    return "1" if word in _TRUE else "0" if word in _FALSE else None


def _moment(value: Any, zone: str | None) -> datetime | None:
    """A clock reading. An instant is read in the zone, UTC by default.

    Text is read as Spark has to read it. With a zone, T-SQL refuses text with an offset instead.
    """
    if isinstance(value, str):
        value = _from_text(value)
        if value is None:
            return None
    if not isinstance(value, datetime):
        return datetime.combine(value, time())
    if value.tzinfo is None:
        return value
    return value.astimezone(ZoneInfo(zone) if zone else UTC).replace(tzinfo=None)


def _from_text(value: str) -> datetime | None:
    """Aware when the text ends in an offset."""
    try:
        if found := _CLOCK.fullmatch(value):
            return datetime.fromisoformat(found[1])
        if not (found := _INSTANT.fullmatch(value)):
            return None
        clock, sign, hours, minutes = found.groups()
        offset = timedelta(hours=int(hours or 0), minutes=int(minutes or 0))
        if int(minutes or 0) > 59 or offset > timedelta(hours=14):
            return None
        utc = datetime.fromisoformat(clock) + (offset if sign == "-" else -offset)
        return utc.replace(tzinfo=UTC)
    except (ValueError, OverflowError):
        return None


def _time_of_day(value: Any) -> time | None:
    if isinstance(value, time):
        return value
    if not isinstance(value, str):
        return _moment(value, None).time()
    found = _TIME_OF_DAY.fullmatch(value)
    try:
        return time.fromisoformat(found[1]) if found else None
    except ValueError:
        return None


def float_bits(value: float) -> str:
    """Exponent and signed 53-bit whole number."""
    if math.isnan(value):
        return "NaN"
    if math.isinf(value):
        return "-Infinity" if value < 0 else "Infinity"
    if abs(value) < 2.2250738585072014e-308:
        return "0"
    mantissa, exponent = math.frexp(value)
    return f"{exponent - 1}:{int(mantissa * 2**53)}"


def row_text(values: Sequence[Any], hows: Sequence[How]) -> str:
    texts = [comparison_text(value, how) for value, how in zip(values, hows, strict=True)]
    return SEPARATOR.join(NULL if text is None else text for text in texts)


def row_hash(values: Sequence[Any], hows: Sequence[How], encoding: Encoding = "utf-16le") -> str:
    return sha256(row_text(values, hows), encoding)


def sha256(text: str, encoding: Encoding = "utf-16le") -> str:
    return hashlib.sha256(text.encode(encoding)).hexdigest()


def bucket(key_hash: str, buckets: int) -> int:
    return int(key_hash[:4], 16) % buckets


def checksum(row_hashes: Iterable[str]) -> int:
    return sum(int(h[:14], 16) for h in row_hashes)


def bucket_rows(rows: Iterable[tuple[str, str]], buckets: int) -> dict[int, tuple[int, int]]:
    """bucket -> (rows, checksum), from (key_hash, row_hash) pairs."""
    found: dict[int, list[str]] = {}
    for key_hash, hashed in rows:
        found.setdefault(bucket(key_hash, buckets), []).append(hashed)
    return {number: (len(hashes), checksum(hashes)) for number, hashes in found.items()}
