"""Spark SQL, for Delta tables in Microsoft Fabric and Databricks."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import date, datetime
from decimal import Decimal

from ..model import Column, ColumnType, Family, Field, How, Relation
from .base import Dialect, can_fail, clock_literal, decimal_type, is_whole_number, split_type

_EPOCH = "DATE'1970-01-01'"
_DAY = "86400000000L"  # microseconds
# The instants SQL Server can hold, in microseconds since 1970: years 1 to 9999.
_FIRST_INSTANT, _LAST_INSTANT = "-62135596800000000L", "253402300799999999L"

# What text must look like to be converted. Spark reads far more, and drops a zone it doesn't expect without a word.
# No backslashes, because a setting changes what they mean in a Spark string.
_DATE = "(?!0000)[0-9]{4}-[0-9]{2}-[0-9]{2}"  # Spark has a year 0, SQL Server doesn't
_SECONDS = ":[0-9]{2}([.][0-9]{1,7})?"
_TIME = f"[0-9]{{2}}:[0-9]{{2}}({_SECONDS})?"
_OFFSET = "(Z|[+-]((0[0-9]|1[0-3]):?[0-5][0-9]|14:?00))"
_END = "(?!(?s:.))"  # "$" would also match before a last line break
_CLOCK_TEXT = f"^ *{_DATE}([ T]{_TIME})? *{_END}"
# Spark can't read an offset after hours and minutes alone.
_INSTANT_TEXT = f"^ *{_DATE}[ T][0-9]{{2}}:[0-9]{{2}}{_SECONDS} *{_OFFSET} *{_END}"
_TIME_TEXT = f"^ *{_TIME} *{_END}"
# Unicode reserves both code points, so real text can't imitate a NULL or a column boundary.
_NULL = r"'\uFFFE'"
_SEPARATOR = r"'\uFFFF'"
_WHOLE_MAX = {"tinyint": 127, "smallint": 2**15 - 1, "int": 2**31 - 1, "bigint": 2**63 - 1}
_PLAIN_TYPES = {
    "boolean": ColumnType(Family.BOOLEAN, "boolean"),
    "float": ColumnType(Family.FLOAT, "float"),
    "double": ColumnType(Family.FLOAT, "double"),
    "date": ColumnType(Family.DATE, "date"),
    "timestamp": ColumnType(Family.TIMESTAMP, "timestamp", scale=6, instant=True),
    "timestamp_ntz": ColumnType(Family.TIMESTAMP, "timestamp_ntz", scale=6),
    "binary": ColumnType(Family.BINARY, "binary"),
}


def _time_of_day(value: str) -> str:
    """Microseconds since midnight of a clock reading."""
    return (
        f"hour({value}) * 3600000000L + minute({value}) * 60000000L "
        f"+ CAST(extract(SECOND FROM {value}) * 1000000 AS BIGINT)"
    )


def _clock_micros(value: str) -> str:
    """Microseconds since 1970 of a clock reading, without going through the session time zone."""
    return f"(datediff(to_date({value}), {_EPOCH}) * {_DAY} + {_time_of_day(value)})"


class SparkSql(Dialect):
    """Builds Spark SQL."""

    name = "spark"
    _count = "COUNT"

    def quote(self, name: str) -> str:
        return "`" + name.replace("`", "``") + "`"

    def literal(self, value: str | datetime | date | Decimal) -> str:
        if isinstance(value, str):
            escaped = value.replace("\\", "\\\\").replace("'", "\\'")
            return f"'{escaped}'"
        if isinstance(value, datetime):
            if value.tzinfo is None:
                return f"TIMESTAMP_NTZ'{clock_literal(value)}'"
            return f"TIMESTAMP'{clock_literal(value)}Z'"
        if isinstance(value, date):
            return f"DATE'{value.isoformat()}'"
        return format(Decimal(value), "f")

    def parse_type(self, native: str) -> ColumnType:
        # Spark 4 appends the collation of a string column: "string collate UTF8_LCASE".
        name, arguments = split_type(native.partition(" collate ")[0])
        numbers = [int(argument) for argument in arguments if argument != "max"]
        if name in _WHOLE_MAX:
            return ColumnType(Family.NUMBER, native, whole_max=_WHOLE_MAX[name])
        if name == "decimal":
            precision, scale = [*numbers, 0][:2] if numbers else [10, 0]
            return decimal_type(native, precision, scale)
        if name in ("string", "varchar", "char"):
            length = numbers[0] if numbers else None
            return ColumnType(Family.TEXT, native, length=length, fixed=name == "char")
        if name == "time":
            return ColumnType(Family.TIME, native, scale=numbers[0] if numbers else 6)
        if name in _PLAIN_TYPES:
            plain = _PLAIN_TYPES[name]
            return ColumnType(plain.family, native, scale=plain.scale, instant=plain.instant)
        return ColumnType(Family.OTHER, native)

    def typed(self, field: Field) -> str:
        column, how = field
        name = self._value(column)
        from_text = column.type.family is Family.TEXT
        match how.family:
            case Family.NUMBER:
                return self._number(column, how.scale)
            case Family.BOOLEAN:
                return f"CAST({f'try_cast({name} AS BOOLEAN)' if from_text else name} AS INT)"
            case Family.DATE:
                return f"datediff({name}, {_EPOCH})"
            case Family.TIMESTAMP:
                return self._timestamp(column, how)
            case Family.TIME:
                if from_text:
                    clock = f"try_cast(concat('1970-01-01 ', trim({name})) AS TIMESTAMP_NTZ)"
                    return f"CASE WHEN {name} rlike '{_TIME_TEXT}' THEN {_time_of_day(clock)} END"
                if column.type.instant:
                    return f"pmod(unix_micros({name}), {_DAY})"
                return f"({_time_of_day(name)})"
            case Family.TEXT:
                return f"rtrim({name})" if how.trim else name
            case Family.GUID:
                return f"lower(rtrim({name}))"
            case Family.BINARY:
                return name
            case Family.FLOAT:
                value = f"try_cast({name} AS DOUBLE)" if from_text else f"CAST({name} AS DOUBLE)"
                if not how.six_digits:
                    return value
                # format_string would write NULL as "null".
                return f"CASE WHEN {value} IS NOT NULL THEN CAST(format_string('%.5e', {value}) AS DOUBLE) END"
        raise ValueError(f"{column.name} can't be compared as {how.family.value}.")

    def text(self, field: Field) -> str:
        typed = self.typed(field)
        text = self._converted(field, typed)
        if not can_fail(field):
            return text
        return self._mark_failed(field.column, typed, f"concat('?', {self._original(field.column)})", text)

    def _value(self, column: Column) -> str:
        """The column, with text taken out of its collation.

        Spark can't join text of two collations. CHAR and VARCHAR columns may have one that their type doesn't name.
        """
        name = self.quote(column.name)
        declared = column.type.native.lower()
        if column.type.family is Family.TEXT and (" collate " in declared or "char" in declared):
            return f"decode(encode({name}, 'UTF-8'), 'UTF-8')"
        return name

    def _converted(self, field: Field, typed: str) -> str:
        column, how = field
        match how.family:
            case Family.NUMBER:
                if is_whole_number(field):
                    return f"CAST({self.quote(column.name)} AS STRING)"
                if how.scale > 6:  # Spark would write a small decimal as 1E-10
                    return f"replace(format_number({typed}, {how.scale}), ',', '')"
                return f"CAST({typed} AS STRING)"
            case Family.BOOLEAN | Family.DATE | Family.TIMESTAMP | Family.TIME:
                return f"CAST({typed} AS STRING)"
            case Family.BINARY:
                return f"hex({typed})"
            case Family.FLOAT:
                return self._float_bits(typed)
        return typed

    def _original(self, column: Column) -> str:
        """The value as stored, for a value that couldn't be converted."""
        name = self._value(column)
        return self._float_bits(f"CAST({name} AS DOUBLE)") if column.type.family is Family.FLOAT else name

    def _number(self, column: Column, scale: int) -> str:
        name = self._value(column)
        kind = f"DECIMAL(38,{scale})"
        match column.type.family:
            case Family.TEXT:
                return f"try_cast({name} AS {kind})"
            case Family.FLOAT:
                return f"try_cast(CAST({name} AS DOUBLE) AS {kind})"
            case Family.BOOLEAN:
                return f"CAST(CAST({name} AS INT) AS {kind})"
        return f"CAST({name} AS {kind})"

    def _timestamp(self, column: Column, how: How) -> str:
        name = self._value(column)
        if column.type.family is Family.DATE:
            return f"CAST(datediff({name}, {_EPOCH}) AS BIGINT) * {_DAY}"
        if column.type.family is Family.TEXT:
            return self._timestamp_from_text(name, how)
        if not column.type.instant:
            return _clock_micros(name)
        return self._instant_micros(name, how)

    def _timestamp_from_text(self, name: str, how: How) -> str:
        """Text with an offset is an instant. Text without one is already a clock reading in the zone.

        With needs_offset it can't be told which zone that is, so it gives NULL.
        """
        instant = f"try_cast({name} AS TIMESTAMP)"
        branches = (
            f"WHEN {name} rlike '{_INSTANT_TEXT}' "
            f"AND unix_micros({instant}) BETWEEN {_FIRST_INSTANT} AND {_LAST_INSTANT} "
            f"THEN {self._instant_micros(instant, how)}"
        )
        if not how.needs_offset:
            clock = _clock_micros(f"try_cast({name} AS TIMESTAMP_NTZ)")
            branches += f" WHEN {name} rlike '{_CLOCK_TEXT}' THEN {clock}"
        return f"CASE {branches} END"

    def _instant_micros(self, value: str, how: How) -> str:
        """Microseconds since 1970 of the clock reading an instant has in the zone."""
        if how.time_zone:
            return f"unix_micros(from_utc_timestamp({value}, {self.literal(how.time_zone)}))"
        return f"unix_micros({value})"

    def _float_bits(self, value: str) -> str:
        """Exponent and signed 53-bit whole number, worked out from the value."""
        size = f"abs({value})"
        guess = f"CAST(floor(log2({size})) AS INT)"
        ratio = f"({size} / pow(2D, {guess}))"  # log2 can round across a power of two
        exponent = f"({guess} + CASE WHEN {ratio} >= 2D THEN 1 WHEN {ratio} < 1D THEN -1 ELSE 0 END)"
        return (
            f"CASE WHEN {value} IS NULL THEN NULL WHEN isnan({value}) THEN 'NaN' "
            f"WHEN {size} = CAST('Infinity' AS DOUBLE) "
            f"THEN CASE WHEN {value} < 0 THEN '-Infinity' ELSE 'Infinity' END "
            f"WHEN {size} < 2.2250738585072014E-308D THEN '0' "
            f"ELSE concat(CAST({exponent} AS STRING), ':', CASE WHEN {value} < 0 THEN '-' ELSE '' END, "
            f"CAST(CAST({size} / pow(2D, {exponent}) * 4503599627370496D AS BIGINT) AS STRING)) END"
        )

    def _source(self, relation: Relation) -> str:
        source = super()._source(relation)
        if relation.query is None and relation.version is not None:
            return f"{source} VERSION AS OF {int(relation.version)}"
        return source

    def _row_text(self, fields: Sequence[Field]) -> str:
        texts = "".join(f", coalesce({self.text(field)}, {_NULL})" for field in fields)
        return f"concat_ws({_SEPARATOR}{texts})"

    def _hash(self, text: str) -> str:
        # Spark holds text as UTF-8. The cast keeps its bytes, where encode would turn invalid ones into U+FFFD.
        data = f"CAST({text} AS BINARY)" if self.encoding == "utf-8" else f"encode({text}, 'UTF-16LE')"
        return f"sha2({data}, 256)"

    def _bucket(self, key_hash: str, buckets: int) -> str:
        return f"CAST(conv(substr({key_hash}, 1, 4), 16, 10) AS INT) % {int(buckets)}"

    def _hash_number(self, row_hash: str) -> str:
        return f"CAST(conv(substr({row_hash}, 1, 14), 16, 10) AS DECIMAL(20,0))"

    def _hex(self, hash_column: str) -> str:
        return hash_column

    def _hash_literal(self, digits: str) -> str:
        return self.literal(digits)

    def _length(self, typed: str, family: Family) -> str:
        if family is Family.TEXT and self.encoding == "utf-16le":
            return f"CAST(octet_length(encode({typed}, 'UTF-16LE')) div 2 AS BIGINT)"
        return f"CAST(octet_length({typed}) AS BIGINT)"
