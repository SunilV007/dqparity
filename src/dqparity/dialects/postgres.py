"""PostgreSQL 12 or later, in a UTF-8 database.

PostgreSQL has no TRY_CAST and one value that can't be converted ends the whole query. So every conversion that could
raise sits in a CASE behind a condition that only lets values through that can't.

A source read through a pipeline gets a new session for every query, which nothing can configure. So no expression
may depend on a setting: DateStyle, TimeZone, extra_float_digits, standard_conforming_strings and so on.
"""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from datetime import date, datetime
from decimal import Decimal

from ..model import Column, ColumnType, Encoding, Family, Field, How, Metric, Relation
from .base import Dialect, clock_literal, decimal_type, split_type

_TYPE = re.compile(r"(?P<name>.*?)(?:\((?P<args>-?\d+(?:,-?\d+)?)\))?(?P<zone> with(?:out)? time zone)?")
_WHOLE_MAX = {"smallint": 2**15 - 1, "integer": 2**31 - 1, "bigint": 2**63 - 1}
_MONEY_WHOLE_MAX = 92_233_720_368_547_758
_UNLIMITED_TEXT = frozenset({"text", "name", "json", "jsonb", "xml", "inet", "cidr", "macaddr", "citext", "enum"})
_PLAIN_FAMILIES = {
    "boolean": Family.BOOLEAN,
    "real": Family.FLOAT,
    "double precision": Family.FLOAT,
    "date": Family.DATE,
    "uuid": Family.GUID,
    "bytea": Family.BINARY,
}
# Types whose cast to text isn't what they print: a cast pads nothing onto char(n) and adds "/32" to an address.
_PRINTED = frozenset({"character", "bpchar", "inet"})

# Unicode reserves both code points, so real text can't imitate a NULL or a column boundary.
_NULL = r"E'\uFFFE'"
_SEPARATOR = r"E'\uFFFF'"
_ARGUMENTS = 100  # the most a function takes, the separator included
_P = 4503599627370496  # 2^52

# What text must look like to be converted. No backslashes, and [0-9] because other digits can't be cast.
_LEAP_YEAR = "(?:[0-9]{2}(?:0[48]|[2468][048]|[13579][26])|(?:0[48]|[2468][048]|[13579][26])00)"
_DATE = (
    "(?!0000)(?:[0-9]{4}-(?:(?:0[13578]|1[02])-(?:0[1-9]|[12][0-9]|3[01])|(?:0[469]|11)-(?:0[1-9]|[12][0-9]|30)"
    f"|02-(?:0[1-9]|1[0-9]|2[0-8]))|{_LEAP_YEAR}-02-29)"
)
_HOUR_MINUTE = "(?:[01][0-9]|2[0-3]):[0-5][0-9]"
_SECONDS = ":[0-5][0-9](?:[.][0-9]{1,7})?"
_TIME = f"{_HOUR_MINUTE}(?:{_SECONDS})?"
_OFFSET = "(?:Z|[+-](?:(?:0[0-9]|1[0-3]):?[0-5][0-9]|14:?00))"
_CLOCK_TEXT = f"^ *{_DATE}(?:[ T]{_TIME})? *$"
_INSTANT_TEXT = f"^ *{_DATE}[ T]{_HOUR_MINUTE}{_SECONDS} *{_OFFSET} *$"
_TIME_TEXT = f"^ *{_TIME} *$"
# The parts of a text that matched, cut to 6 decimals: PostgreSQL would round a 7th, the other engines cut it.
_CLOCK_PART = "[0-9]{4}-[0-9]{2}-[0-9]{2}(?:[ T][0-9]{2}:[0-9]{2}(?::[0-9]{2}(?:[.][0-9]{1,6})?)?)?"
_TIME_PART = "[0-9]{2}:[0-9]{2}(?::[0-9]{2}(?:[.][0-9]{1,6})?)?"
_OFFSET_PART = "(?:Z|[+-][0-9]{2}:?[0-9]{2})$"
_MANTISSA = "^ *[+-]?(?:[0-9]+(?:[.][0-9]*)?|[.][0-9]+)"
_NUMBER_TEXT = f"{_MANTISSA}(?:[eE][+-]?[0-9]{{1,3}})? *$"
_FLOAT_TEXT = f"{_MANTISSA}(?:[eE][+-]?[0-9]{{1,4}})? *$"
_MAX_NUMBER_TEXT = 1000  # far longer text could overflow numeric
# Halfway to the next float after the largest one, and halfway between the smallest normal float and the one below.
_FLOAT_OVERFLOW = "1.797693134862315807937289714053e308"
_FLOAT_UNDERFLOW = "2.2250738585072011360574e-308"
_SMALLEST_NORMAL = "'2.2250738585072014e-308'::float8"


def _microseconds(function: str, value: str) -> str:
    """The 8 bytes PostgreSQL sends for a time or timestamp: its exact microseconds, on every version."""
    return f"('x' || encode({function}({value}), 'hex'))::bit(64)::bigint"


def _clock_micros(value: str) -> str:
    """Microseconds since 1970 of a timestamp without time zone. PostgreSQL counts from 2000."""
    return f"({_microseconds('timestamp_send', value)} + 946684800000000)"


def _float_bits(value: str) -> str:
    """Exponent and signed 53-bit whole number, read from the bytes of the float."""
    bits = f"('x' || encode(float8send(abs({value})), 'hex'))::bit(64)::bigint"
    return (
        f"CASE WHEN {value} IS NULL THEN NULL WHEN {value} = 'NaN' THEN 'NaN' "
        f"WHEN {value} = 'Infinity' THEN 'Infinity' WHEN {value} = '-Infinity' THEN '-Infinity' "
        f"WHEN abs({value}) < {_SMALLEST_NORMAL} THEN '0' "
        f"ELSE ({bits} / {_P} - 1023)::text || ':' || CASE WHEN {value} < 0 THEN '-' ELSE '' END "
        f"|| ({bits} % {_P} + {_P})::text END"
    )


def _digits(value: str, digits: int) -> str:
    """A float with this many significant digits. float8's own text depends on extra_float_digits, this doesn't."""
    return f"to_char({value}, '9.{'9' * (digits - 1)}EEEE')"


def _six_digits(value: str) -> str:
    """The float nearest to the value rounded to 6 significant digits. NaN, infinities and NULL stay as they are."""
    # NaN sorts above infinity here, so both fail the test, as NULL does. to_char can't write either of them.
    return f"CASE WHEN abs({value}) < 'Infinity'::float8 THEN {_digits(value, 6)}::float8 ELSE {value} END"


def _shortest_decimal(value: str) -> str:
    """The shortest decimal that reads back as the same float, which is what Spark's cast gives.

    The value must be finite. Anything below 1e-300 rounds to zero at every scale.
    """
    fifteen, sixteen = _digits(value, 15), _digits(value, 16)
    by_digits = (
        f"(CASE WHEN abs({value}) < 1e-300 THEN '0' WHEN {fifteen}::float8 = {value} THEN {fifteen} "
        f"WHEN {sixteen}::float8 = {value} THEN {sixteen} ELSE {_digits(value, 17)} END)::numeric"
    )
    # With the usual setting float8's own text is that decimal already, at a fifth of the cost.
    return f"CASE WHEN current_setting('extra_float_digits')::int > 0 THEN {value}::text::numeric ELSE {by_digits} END"


class PostgresSql(Dialect):
    """Builds PostgreSQL."""

    name = "postgres"
    encodings: tuple[Encoding, ...] = ("utf-8",)
    encoding: Encoding = "utf-8"
    _count = "COUNT"

    def quote(self, name: str) -> str:
        return '"' + name.replace('"', '""') + '"'

    def literal(self, value: str | datetime | date | Decimal) -> str:
        if isinstance(value, str):
            quoted = value.replace("'", "''")
            if "\\" not in value:
                return f"'{quoted}'"
            return "E'" + quoted.replace("\\", "\\\\") + "'"
        if isinstance(value, datetime):
            clock = clock_literal(value).replace("T", " ")
            return f"TIMESTAMP '{clock}'" if value.tzinfo is None else f"TIMESTAMPTZ '{clock}+00'"
        if isinstance(value, date):
            return f"DATE '{value.isoformat()}'"
        return format(Decimal(value), "f")

    def parse_type(self, native: str) -> ColumnType:
        """A type as format_type prints it. An enum is reported as "enum" and a domain as its base type."""
        found = _TYPE.fullmatch(native.strip().lower().replace(", ", ","))
        other = ColumnType(Family.OTHER, native)
        if found is None:
            return other
        name, zone = found["name"], found["zone"]
        numbers = [int(number) for number in found["args"].split(",")] if found["args"] else []
        if name in ("timestamp", "time"):
            if zone is None or (name == "time" and zone == " with time zone"):
                return other
            family = Family.TIMESTAMP if name == "timestamp" else Family.TIME
            scale = numbers[0] if numbers else 6
            return ColumnType(family, native, scale=scale, instant=zone == " with time zone")
        if zone is not None:
            return other
        if name in _WHOLE_MAX:
            return ColumnType(Family.NUMBER, native, whole_max=_WHOLE_MAX[name])
        if name == "money":
            return ColumnType(Family.NUMBER, native, scale=2, whole_max=_MONEY_WHOLE_MAX)
        if name == "numeric":
            if not numbers:
                return ColumnType(Family.NUMBER, native, scale=6)
            precision, scale = [*numbers, 0][:2]
            digits = max(precision - scale, 0)  # a scale can be negative, or larger than the precision
            if digits > 38:  # more than the other side can hold, so it doesn't limit the decimals compared
                return ColumnType(Family.NUMBER, native, scale=max(scale, 0))
            return decimal_type(native, digits + max(scale, 0), max(scale, 0))
        if name in ("character varying", "character", "bpchar"):
            length = numbers[0] if numbers else None
            return ColumnType(Family.TEXT, native, length=length, fixed=name != "character varying")
        if name in _UNLIMITED_TEXT or name.endswith(".citext"):
            return ColumnType(Family.TEXT, native)
        if name in _PLAIN_FAMILIES:
            return ColumnType(_PLAIN_FAMILIES[name], native)
        return other

    def typed(self, field: Field) -> str:
        column, how = field
        name = self.quote(column.name)
        from_text = column.type.family is Family.TEXT
        match how.family:
            case Family.NUMBER:
                return self._number(column, how.scale)
            case Family.BOOLEAN:
                return self._boolean_from_text(column) if from_text else f"{name}::int"
            case Family.DATE:
                return f"CASE WHEN isfinite({name}) THEN {name} - DATE '1970-01-01' END"
            case Family.TIMESTAMP:
                return self._timestamp(column, how)
            case Family.TIME:
                return self._time(column)
            case Family.TEXT:
                value = self._as_text(column)
                return f"rtrim({value}, ' ')" if how.trim else value
            case Family.GUID:
                return f"lower(rtrim({name}::text, ' '))" if from_text else f"{name}::text"
            case Family.BINARY:
                return name
            case Family.FLOAT:
                value = self._float_from_text(column) if from_text else f"{name}::float8"
                return _six_digits(value) if how.six_digits else value
        raise ValueError(f"{column.name} can't be compared as {how.family.value}.")

    def text(self, field: Field) -> str:
        converted = self._converted(field, self.typed(field))
        if not self._can_fail(field):
            return converted
        # NULL when the value is NULL, because '?' || NULL is NULL.
        return f"coalesce({converted}, '?' || {self._original(field.column)})"

    def _can_fail(self, field: Field) -> bool:
        """Whether a value that isn't NULL can have no converted form."""
        stored, compared = field.column.type.family, field.how.family
        if stored is Family.TEXT:
            return compared not in (Family.TEXT, Family.GUID)
        if stored is Family.NUMBER:  # numeric has NaN and infinities
            return split_type(field.column.type.native)[0] not in _WHOLE_MAX
        if stored is Family.FLOAT:
            return compared is Family.NUMBER
        return stored in (Family.DATE, Family.TIMESTAMP, Family.TIME)  # infinity, and 24:00

    def _converted(self, field: Field, typed: str) -> str:
        column, how = field
        match how.family:
            case Family.NUMBER:
                if how.scale == 0 and column.type.native.lower() in _WHOLE_MAX:
                    return f"{self.quote(column.name)}::text"
                return f"({typed})::text"
            case Family.BOOLEAN | Family.DATE | Family.TIMESTAMP | Family.TIME:
                return f"({typed})::text"
            case Family.BINARY:
                return f"upper(encode({typed}, 'hex'))"
            case Family.FLOAT:
                return _float_bits(typed)
        return typed

    def _original(self, column: Column) -> str:
        """The value as stored, for a value that couldn't be converted."""
        name = self.quote(column.name)
        match column.type.family:
            case Family.FLOAT:
                return _float_bits(f"{name}::float8")
            case Family.TEXT:
                return self._as_text(column)
            case Family.DATE:  # "infinity" reads the same everywhere, other dates follow DateStyle
                parts = (f"lpad(extract({part} from {name})::int::text, 2, '0')" for part in ("month", "day"))
                written = f"concat_ws('-', extract(year from {name})::int, {', '.join(parts)})"
                return f"CASE WHEN isfinite({name}) THEN {written} ELSE {name}::text END"
            case Family.TIMESTAMP:
                written = f"to_char({self._clock(column)}, 'YYYY-MM-DD HH24:MI:SS.US BC')"
                return f"CASE WHEN isfinite({name}) THEN {written} ELSE {name}::text END"
        return f"{name}::text"

    def _as_text(self, column: Column) -> str:
        name = self.quote(column.name)
        if split_type(column.type.native)[0] in _PRINTED or column.type.native.lower() in _PRINTED:
            return f"CASE WHEN {name} IS NOT NULL THEN concat({name}) END"
        return f"{name}::text"

    def _matched_text(self, column: Column) -> str:
        """Text to match against a pattern. A nondeterministic collation can't be used with one."""
        return f'({self.quote(column.name)}::text COLLATE "C")'

    def _number(self, column: Column, scale: int) -> str:
        name = self.quote(column.name)
        native = column.type.native.lower()
        limit = 38 - scale  # digits before the point
        # The first value that rounds up to 10^limit, which a decimal(38, scale) can't hold.
        first = f"{'9' * limit or '0'}.{'9' * scale}5"
        match column.type.family:
            case Family.TEXT:
                value = self._matched_text(column)
                number = f"{value}::numeric"
                return (
                    f"CASE WHEN length({value}) <= {_MAX_NUMBER_TEXT} AND {value} ~ '{_NUMBER_TEXT}' THEN "
                    f"CASE WHEN {number} > -{first} AND {number} < {first} THEN round({number}, {scale}) END END"
                )
            case Family.FLOAT:
                value = f"{name}::float8"
                return (
                    f"CASE WHEN {value} > '-1e{limit}'::float8 AND {value} < '1e{limit}'::float8 "
                    f"THEN round({_shortest_decimal(value)}, {scale}) END"
                )
            case Family.BOOLEAN:
                return f"round({name}::int::numeric, {scale})"
        if native in _WHOLE_MAX:
            return f"round({name}::numeric, {scale})"
        value = f"{name}::numeric" if native == "money" else name
        # NaN sorts above every number, so the upper limit catches it.
        return f"CASE WHEN {value} > -{first} AND {value} < {first} THEN round({value}, {scale}) END"

    def _metric(self, metric: Metric) -> str:
        if metric.field is None or metric.field.how.family is not Family.FLOAT or metric.kind == "nulls":
            return super()._metric(metric)
        # As text with all 17 digits: a float itself comes back rounded when extra_float_digits is low.
        value = f"{metric.kind.upper()}({self.typed(metric.field)})"
        return (
            f"CASE WHEN {value} = 'NaN' THEN 'NaN' WHEN {value} = 'Infinity' THEN 'Infinity' "
            f"WHEN {value} = '-Infinity' THEN '-Infinity' ELSE {_digits(value, 17)} END"
        )

    def _boolean_from_text(self, column: Column) -> str:
        """The words Spark reads as booleans."""
        value = f"lower(btrim({self._matched_text(column)}, ' '))"
        return (
            f"CASE WHEN {value} IN ('1', 't', 'true', 'y', 'yes') THEN 1 "
            f"WHEN {value} IN ('0', 'f', 'false', 'n', 'no') THEN 0 END"
        )

    def _timestamp(self, column: Column, how: How) -> str:
        name = self.quote(column.name)
        # The last year whose microseconds since 1970 fit in a bigint, as in Spark.
        if column.type.family is Family.DATE:
            return (
                f"CASE WHEN isfinite({name}) AND {name} < DATE '294247-01-01' "
                f"THEN ({name} - DATE '1970-01-01')::bigint * 86400000000 END"
            )
        if column.type.family is Family.TEXT:
            return self._timestamp_from_text(column, how)
        clock = self._clock(column, how.time_zone)
        return f"CASE WHEN {self._has_clock(column)} THEN {_clock_micros(clock)} END"

    def _clock(self, column: Column, zone: str | None = None) -> str:
        """A date-time column as a clock reading. An instant is read in the zone, UTC by default."""
        name = self.quote(column.name)
        if not column.type.instant:
            return name
        return f"({name} AT TIME ZONE {self.literal(zone or 'UTC')})"

    def _has_clock(self, column: Column) -> str:
        """Whether a date-time is finite and far from the limits, where moving it to a zone or counting it raises."""
        name = self.quote(column.name)
        if not column.type.instant:
            return f"isfinite({name}) AND {name} < TIMESTAMP '294247-01-01'"
        return (
            f"isfinite({name}) AND {name} >= TIMESTAMPTZ '4700-01-01 00:00:00+00 BC' "
            f"AND {name} < TIMESTAMPTZ '294247-01-01 00:00:00+00'"
        )

    def _timestamp_from_text(self, column: Column, how: How) -> str:
        """Text with an offset is an instant. Text without one is already a clock reading in the zone.

        With needs_offset it can't be told which zone that is, so it gives NULL.
        """
        value = self._matched_text(column)
        clock = f"substring({value} from '{_CLOCK_PART}')"
        offset = f"substring(rtrim({value}, ' ') from '{_OFFSET_PART}')"
        instant = f"({clock} || {offset})::timestamptz"
        moved = f"({instant} AT TIME ZONE {self.literal(how.time_zone or 'UTC')})"
        # Years 1 to 9999.
        branches = (
            f"WHEN {value} ~ '{_INSTANT_TEXT}' THEN CASE WHEN {instant} >= TIMESTAMPTZ '0001-01-01 00:00:00+00' "
            f"AND {instant} < TIMESTAMPTZ '10000-01-01 00:00:00+00' THEN {_clock_micros(moved)} END"
        )
        if not how.needs_offset:
            branches += f" WHEN {value} ~ '{_CLOCK_TEXT}' THEN {_clock_micros(f'{clock}::timestamp')}"
        return f"CASE {branches} END"

    def _time(self, column: Column) -> str:
        """Microseconds since midnight."""
        name = self.quote(column.name)
        if column.type.family is Family.TEXT:
            value = self._matched_text(column)
            clock = f"substring({value} from '{_TIME_PART}')::time"
            return f"CASE WHEN {value} ~ '{_TIME_TEXT}' THEN {_microseconds('time_send', clock)} END"
        if column.type.family is Family.TIMESTAMP:
            clock = f"{self._clock(column)}::time"
            return f"CASE WHEN {self._has_clock(column)} THEN {_microseconds('time_send', clock)} END"
        # 24:00 is a time of its own here, and nowhere else.
        return f"CASE WHEN {name} < TIME '24:00' THEN {_microseconds('time_send', name)} END"

    def _float_from_text(self, column: Column) -> str:
        """The nearest float, with infinity and zero beyond the range, where PostgreSQL's own cast raises."""
        value = self._matched_text(column)
        number = f"{value}::numeric"
        return (
            f"CASE WHEN length({value}) <= {_MAX_NUMBER_TEXT} AND {value} ~ '{_FLOAT_TEXT}' THEN "
            f"CASE WHEN {number} >= {_FLOAT_OVERFLOW} THEN 'Infinity'::float8 "
            f"WHEN {number} <= -{_FLOAT_OVERFLOW} THEN '-Infinity'::float8 "
            f"WHEN abs({number}) < {_FLOAT_UNDERFLOW} THEN 0::float8 ELSE {number}::float8 END END"
        )

    def _row_text(self, fields: Sequence[Field]) -> str:
        texts = [f"coalesce({self.text(field)}, {_NULL})" for field in fields]
        if not texts:
            return "''"
        while True:
            size = _ARGUMENTS - 1
            texts = [
                f"concat_ws({_SEPARATOR}, {', '.join(texts[start : start + size])})"
                for start in range(0, len(texts), size)
            ]
            if len(texts) == 1:
                return texts[0]

    def _hash(self, text: str) -> str:
        return f"sha256(convert_to({text}, 'UTF8'))"

    def _select_hashed(
        self, hashes: Mapping[str, str], columns: str, relation: Relation, where: str | None = None
    ) -> str:
        unique = set(hashes.values())
        if len(unique) == len(hashes):
            return super()._select_hashed(hashes, columns, relation, where)
        # Without keys both names are the same hash, which PostgreSQL would calculate for each. A function in FROM
        # does it once. With keys nothing is needed: _bucket and _hash_number name their hash once, and hashes_query
        # then calculates the row hash only for the rows it chooses.
        named = ", ".join(f"dqparity0.dqparity_hash AS {name}" for name in hashes)
        once = f"unnest(ARRAY[{unique.pop()}]) AS dqparity0(dqparity_hash)"
        return f"SELECT {named}{columns} FROM {self._source(relation)}, {once}{self._where(relation, where)}"

    def _bucket(self, key_hash: str, buckets: int) -> str:
        # Names the hash once: PostgreSQL calculates it again for every use of its name.
        return f"('x' || encode(substr({key_hash}, 1, 2), 'hex'))::bit(16)::int % {int(buckets)}"

    def _hash_number(self, row_hash: str) -> str:
        return f"('x' || encode(substr({row_hash}, 1, 7), 'hex'))::bit(56)::bigint"

    def _is_chosen(self, bucket: str, buckets: int, chosen: Sequence[int]) -> str:
        mask = bytearray(buckets)
        for number in chosen:
            mask[number] = 1
        return f"get_byte(decode('{mask.hex()}', 'hex'), {bucket}) = 1"

    def _hex(self, hash_column: str) -> str:
        return f"encode({hash_column}, 'hex')"

    def _hash_literal(self, digits: str) -> str:
        return f"decode('{digits}', 'hex')"

    def _length(self, typed: str, family: Family) -> str:
        return f"octet_length({typed})"

    def _exact(self, number: str) -> str:
        return f"({number})::text"
