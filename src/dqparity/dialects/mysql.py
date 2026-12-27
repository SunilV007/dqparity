"""MySQL 5.7 and later and MariaDB 10.6 and later.

A conversion that fails there gives 0 or the largest value with only a warning, so every conversion that could fail
sits behind a condition. No query depends on a session setting (sql_mode, time zone, character set of the
connection): a source may be read on connections that can't be configured.
"""

from __future__ import annotations

import re
from collections.abc import Sequence
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal

from ..errors import DQParityError
from ..model import Column, ColumnType, Encoding, Family, Field, How, Relation
from .base import Dialect, clock_literal, decimal_type

# Unicode reserves both code points, so real text can't imitate a NULL or a column boundary.
_NULL = "_utf8mb4 X'EFBFBE'"
_SEPARATOR = "_utf8mb4 X'EFBFBF'"
_CHARSETS: dict[Encoding, str] = {"utf-8": "utf8mb4", "utf-16le": "utf16le"}
_MAX_DECIMALS = 30  # of a DECIMAL
_MAX_DIGITS = 65

_EPOCH = "DATE '1970-01-01'"
_DAY = 86_400_000_000  # microseconds
# The instants SQL Server can hold, in microseconds since 1970: years 1 to 9999.
_FIRST_INSTANT, _LAST_INSTANT = -62_135_596_800_000_000, 253_402_300_799_999_999
# CONVERT_TZ returns its input unchanged outside the range of a TIMESTAMP, which on 5.7 ends in January 2038.
_FIRST_ZONED, _LAST_ZONED = _DAY, 2_145_830_400_000_000  # 1970-01-02 and 2037-12-31
# A float of at least this size has no digit after the 30th decimal.
_LAST_EXACT_FLOAT = "1e-13"
_LARGEST_DOUBLE = "1.7976931348623157e308"

# What text must look like to be converted, once the spaces around it are gone. No backslashes and no lookahead:
# MySQL 5.7, MySQL 8 and MariaDB each have their own regular expressions.
_YEAR = "([1-9][0-9]{3}|0[1-9][0-9]{2}|00[1-9][0-9]|000[1-9])"  # there is no year 0
_MONTH_DAY = "((0[13578]|1[02])-(0[1-9]|[12][0-9]|3[01])|(0[469]|11)-(0[1-9]|[12][0-9]|30)|02-(0[1-9]|1[0-9]|2[0-8]))"
_LEAP_DAY = "([0-9]{2}(0[48]|[2468][048]|[13579][26])|(0[48]|[2468][048]|[13579][26])00)-02-29"
_DATE = f"({_YEAR}-{_MONTH_DAY}|{_LEAP_DAY})"
_MINUTES = "([01][0-9]|2[0-3]):[0-5][0-9]"
_SECONDS = ":[0-5][0-9]([.][0-9]{1,7})?"
_TIME = f"{_MINUTES}({_SECONDS})?"
_OFFSET = "(Z|[-+]((0[0-9]|1[0-3]):?[0-5][0-9]|14:?00))"
_CLOCK_TEXT = f"^{_DATE}([ T]{_TIME})?$"
_INSTANT_TEXT = f"^{_DATE}[ T]{_MINUTES}{_SECONDS} *{_OFFSET}$"
_TIME_TEXT = f"^{_TIME}$"
_FLOAT_TEXT = "^[-+]?([0-9]+([.][0-9]*)?|[.][0-9]+)([eE][-+]?[0-9]+)?$"

_WHOLE_BITS = {"tinyint": 8, "smallint": 16, "mediumint": 24, "int": 32, "integer": 32, "bigint": 64}
_PLAIN_FAMILIES = {"float": Family.FLOAT, "double": Family.FLOAT, "real": Family.FLOAT, "date": Family.DATE}
_PLAIN_FAMILIES |= {"uuid": Family.GUID, "json": Family.TEXT}
_TEXT_LENGTHS = {"tinytext": 255, "text": 65535, "mediumtext": None, "longtext": None}
_BINARY_LENGTHS = {"tinyblob": 255, "blob": 65535, "mediumblob": None, "longblob": None}

_TYPE = re.compile(r"\s*([a-z0-9_]+)\s*(?:\((.*)\))?(.*)", re.IGNORECASE | re.DOTALL)
_COMMENT = re.compile(r"/\*.*?\*/", re.DOTALL)  # MariaDB marks old and compressed columns with one
_QUOTED = re.compile(r"'((?:[^']|'')*)'")

_TEMPORAL = (Family.DATE, Family.TIMESTAMP, Family.TIME)


def _quote(name: str) -> str:
    return "`" + name.replace("`", "``") + "`"


def _type_name(native: str) -> str:
    match = _TYPE.fullmatch(_COMMENT.sub("", native))
    return match[1].lower() if match else ""


def _matches(value: str, pattern: str, allowed: str) -> str:
    """Whether the whole text matches. `allowed` lists the characters it can hold at all.

    "$" also matches before a last line break, and MySQL 5.7 stops reading at a zero byte.
    """
    return f"{value} REGEXP '{pattern}' AND {value} NOT REGEXP '[^{allowed}]' AND LOCATE(_utf8mb4 X'00', {value}) = 0"


def _trimmed(function: str, value: str) -> str:
    """RTRIM or TRIM. In MariaDB's sql_mode ORACLE they give NULL for an empty result."""
    return f"IFNULL({function}({value}), LEFT({value}, 0))"


def _number(value: str) -> str:
    """Digits cut out of a matched text, or 0 when there are none."""
    return f"CAST(CONCAT('0', {value}) AS SIGNED)"


def _time_of_text(value: str, start: int) -> str:
    """Microseconds since midnight of hh:mm[:ss[.f]] that begins at `start`. A seventh decimal is cut."""
    return (
        f"{_number(f'SUBSTRING({value}, {start}, 2)')} * 3600000000 "
        f"+ {_number(f'SUBSTRING({value}, {start + 3}, 2)')} * 60000000 "
        f"+ {_number(f'SUBSTRING({value}, {start + 6}, 2)')} * 1000000 "
        f"+ CAST(SUBSTRING(CONCAT(SUBSTRING({value}, {start + 9}), '000000'), 1, 6) AS SIGNED)"
    )


def _clock_of_text(value: str) -> str:
    """Microseconds since 1970 of a matched date and time."""
    return f"(DATEDIFF(LEFT({value}, 10), {_EPOCH}) * {_DAY} + {_time_of_text(value, 12)})"


def _time_of_day(value: str) -> str:
    """Microseconds since midnight. TIME_TO_SEC has decimals on MariaDB, so it isn't used."""
    return f"(HOUR({value}) * 3600 + MINUTE({value}) * 60 + SECOND({value})) * 1000000 + MICROSECOND({value})"


def _real_date(value: str) -> str:
    """Whether a stored date exists: no zero parts, no 31 April and no year 0."""
    return f"YEAR({value}) > 0 AND DAYOFMONTH({value}) BETWEEN 1 AND DAYOFMONTH(LAST_DAY({value}))"


def _six_digits(value: str) -> str:
    """The double nearest to the value rounded to 6 significant digits.

    The digits and the power of ten are read as text, which the server converts exactly at every size.
    """
    shift = f"(5 - CAST(FLOOR(LOG10(ABS({value}))) AS SIGNED))"  # decimal places that leave 6 digits
    scaled = (
        f"CASE WHEN {shift} >= 0 THEN {value} * POW(10, LEAST({shift}, 300)) * POW(10, GREATEST({shift} - 300, 0)) "
        f"ELSE {value} / POW(10, -{shift}) END"
    )
    # NULL first: in MariaDB's sql_mode ORACLE, CONCAT skips NULLs and would give 0.
    return (
        f"CASE WHEN {value} IS NULL THEN NULL WHEN {value} = 0 THEN 0e0 "
        f"ELSE CONCAT(CAST(ROUND({scaled}) AS SIGNED), 'e', -{shift}) + 0e0 END"
    )


def _double(column: Column) -> str:
    """A float column as a double, as clients get it.

    From a FLOAT the server never gives out more than 6 digits, and from a DOUBLE(10,5) never more than 5 decimals,
    although it may store -3.0056000000000003.
    """
    name = _quote(column.name)
    shortened = column.type.six_digits or "," in column.type.native
    return f"(CAST({name} AS CHAR) + 0e0)" if shortened else f"({name} + 0e0)"


def _unix_micros(value: str) -> str:
    """The stored moment of a TIMESTAMP, whatever the session's zone is. The zero value becomes NULL."""
    return f"CAST(NULLIF(UNIX_TIMESTAMP({value}), 0) * 1000000 AS SIGNED)"


def _overflow(value: str) -> str:
    """An error for a text that the server replaced by NULL because it is longer than max_allowed_packet.

    Left as NULL it would hash like a real NULL. EXP fails in every sql_mode, and the message quotes the text.
    """
    reason = "dqparity: a row or value is longer than max_allowed_packet, raise that server setting"
    return f"EXP(LENGTH('{reason}') + 1000 + IFNULL(LENGTH({value}), 0))"


class MySql(Dialect):
    """Builds SQL for MySQL and MariaDB.

    Text in results and names in queries need a connection that uses utf8mb4. Hashes don't depend on it.
    """

    name = "mysql"
    encoding: Encoding = "utf-8"
    _count = "COUNT"

    def quote(self, name: str) -> str:
        return _quote(name)

    def literal(self, value: str | datetime | date | Decimal) -> str:
        if isinstance(value, str):
            return f"_utf8mb4 X'{value.encode('utf-8').hex()}'"  # no sql_mode changes what this means
        if isinstance(value, datetime):
            return f"TIMESTAMP '{clock_literal(value).replace('T', ' ')}'"
        if isinstance(value, date):
            return f"DATE '{value.isoformat()}'"
        return format(Decimal(value), "f")

    def parse_type(self, native: str) -> ColumnType:
        """What information_schema.columns.column_type says."""
        match = _TYPE.fullmatch(_COMMENT.sub("", native))
        if match is None:
            return ColumnType(Family.OTHER, native)
        name, written, rest = match[1].lower(), match[2] or "", match[3].lower()
        numbers = [int(part) for part in written.split(",") if part.strip().isdigit()]
        size = numbers[0] if numbers else None
        if name in _WHOLE_BITS:
            signed = "unsigned" not in rest and "zerofill" not in rest  # zerofill implies unsigned
            bits = _WHOLE_BITS[name] - signed
            return ColumnType(Family.NUMBER, native, whole_max=2**bits - 1)
        if name in ("decimal", "numeric", "dec", "fixed"):
            precision, scale = [*numbers, 0][:2] if numbers else [10, 0]
            return decimal_type(native, precision, scale)
        if name == "year":
            return ColumnType(Family.NUMBER, native, whole_max=2155)
        if name == "bit":
            return ColumnType(Family.BOOLEAN if size in (None, 1) else Family.OTHER, native)
        if name in _PLAIN_FAMILIES:
            return ColumnType(_PLAIN_FAMILIES[name], native, six_digits=name == "float")
        if name == "datetime":
            return ColumnType(Family.TIMESTAMP, native, scale=size or 0)
        if name == "timestamp":
            return ColumnType(Family.TIMESTAMP, native, scale=size or 0, instant=True, utc_only=True)
        if name == "time":
            return ColumnType(Family.TIME, native, scale=size or 0)
        if name in ("char", "varchar"):
            return ColumnType(Family.TEXT, native, length=1 if size is None else size, fixed=name == "char")
        if name in _TEXT_LENGTHS:
            return ColumnType(Family.TEXT, native, length=_TEXT_LENGTHS[name])
        if name in ("enum", "set"):
            items = [len(item.replace("''", "'")) for item in _QUOTED.findall(written)]
            longest = max(items, default=0) if name == "enum" else sum(items) + max(len(items) - 1, 0)
            return ColumnType(Family.TEXT, native, length=longest)
        if name in ("binary", "varbinary"):
            return ColumnType(Family.BINARY, native, length=1 if size is None else size)
        if name in _BINARY_LENGTHS:
            return ColumnType(Family.BINARY, native, length=_BINARY_LENGTHS[name])
        return ColumnType(Family.OTHER, native)

    def typed(self, field: Field) -> str:
        column, how = field
        name = self.quote(column.name)
        stored = column.type.family
        match how.family:
            case Family.NUMBER:
                return self._as_decimal(column, how.scale)
            case Family.BOOLEAN:
                return self._boolean_from_text(column) if stored is Family.TEXT else f"({name} + 0)"
            case Family.DATE:
                return f"CASE WHEN {_real_date(name)} THEN DATEDIFF({name}, {_EPOCH}) END"
            case Family.TIMESTAMP:
                return self._timestamp(column, how)
            case Family.TIME:
                return self._time(column)
            case Family.TEXT:
                value = self._chars(column)
                return _trimmed("RTRIM", value) if how.trim and not column.type.fixed else value
            case Family.GUID:
                return f"LOWER({_trimmed('RTRIM', self._chars(column))})"
            case Family.BINARY:
                return name
            case Family.FLOAT:
                return self._float(column, how)
        raise ValueError(f"{column.name} can't be compared as {how.family.value}.")

    def text(self, field: Field) -> str:
        column = field.column
        text = self._converted(field)
        if not self._can_fail(field):
            return text
        # Not IS NULL: in a WHERE clause that is also true for a zero date in a NOT NULL column.
        marked = f"CONCAT(_utf8mb4 X'3F', {self._original(column)})"
        return f"IFNULL({text}, IF({self.quote(column.name)} <=> NULL, NULL, {marked}))"

    def before(self, column: Column, value: datetime | date | Decimal) -> str:
        if not (column.type.utc_only and isinstance(value, datetime)):
            return super().before(column, value)
        # A date-time literal would be read in the session's zone. NULL and the zero value count as before.
        return f"IFNULL(UNIX_TIMESTAMP({self.quote(column.name)}), 0) < {self._epoch_seconds(value)}"

    def since(self, column: Column, value: datetime | date | Decimal) -> str:
        if not (column.type.utc_only and isinstance(value, datetime)):
            return super().since(column, value)
        return f"UNIX_TIMESTAMP({self.quote(column.name)}) >= {self._epoch_seconds(value)}"

    def _epoch_seconds(self, value: datetime) -> int:
        instant = value if value.tzinfo else value.replace(tzinfo=UTC)
        return (instant - datetime(1970, 1, 1, tzinfo=UTC)) // timedelta(seconds=1)

    def _chars(self, column: Column) -> str:
        """The column as utf8mb4 text. A CHAR is trimmed, as the server does unless PAD_CHAR_TO_FULL_LENGTH is set."""
        value = f"CONVERT({self.quote(column.name)} USING utf8mb4)"
        return _trimmed("RTRIM", value) if column.type.fixed else value

    def _bare_text(self, column: Column) -> str:
        """Text without the spaces around it, in a binary collation, to match against the forms that are converted."""
        return f"{_trimmed('TRIM', self._chars(column))} COLLATE utf8mb4_bin"

    def _boolean_from_text(self, column: Column) -> str:
        value = f"LOWER({self._bare_text(column)}) COLLATE utf8mb4_bin"
        return (
            f"CASE WHEN {value} IN ('1', 't', 'true', 'y', 'yes') THEN 1 "
            f"WHEN {value} IN ('0', 'f', 'false', 'n', 'no') THEN 0 END"
        )

    def _as_decimal(self, column: Column, scale: int) -> str:
        """The value as a DECIMAL with `scale` decimals, at most 30. NULL when it doesn't fit."""
        name = self.quote(column.name)
        stored = column.type.family
        decimals = min(scale, _MAX_DECIMALS)
        kind = f"DECIMAL({_MAX_DIGITS},{decimals})"
        limit = "1" + "0" * (38 - scale)
        if stored is Family.TEXT:
            value = self._bare_text(column)
            number = f"CAST({value} AS {kind})"
            # DECIMAL compares exactly, which a double wouldn't. Too large a value becomes the largest one.
            return (
                f"CASE WHEN {_matches(value, self._number_text(scale), '-0-9.+eE')} "
                f"THEN CASE WHEN ABS({number}) < {limit} THEN {number} END END"
            )
        if stored is Family.FLOAT:
            value = _double(column)
            usable = f"ABS({value}) < 1e{38 - scale}"
            if scale > _MAX_DECIMALS:
                usable += f" AND ({value} = 0 OR ABS({value}) >= {_LAST_EXACT_FLOAT})"
            # Directly from the double: by way of CHAR, MySQL 8 drops digits of small negative numbers.
            return f"CASE WHEN {usable} THEN CAST({value} AS {kind}) END"
        if stored is Family.BOOLEAN or _type_name(column.type.native) == "year":
            return f"CAST({name} + 0 AS {kind})"
        if self._may_overflow(column, scale):
            return f"CASE WHEN ABS({name}) < 1{'0' * (_MAX_DIGITS - decimals)} THEN CAST({name} AS {kind}) END"
        return f"CAST({name} AS {kind})"

    def _may_overflow(self, column: Column, scale: int) -> bool:
        """Whether a decimal column can hold more digits than fit beside `scale` decimals."""
        whole_max = column.type.whole_max
        digits = len(str(whole_max)) if whole_max is not None else _MAX_DIGITS
        return column.type.family is Family.NUMBER and digits + min(scale, _MAX_DECIMALS) > _MAX_DIGITS

    def _number_text(self, scale: int) -> str:
        """Text that is a number: a sign, digits, a decimal point and an exponent, all but the digits optional.

        The digit limits keep the server's reading exact. Above scale 30 it must not have to round.
        """
        if scale > _MAX_DECIMALS:
            return "^[-+]?(0*[0-9]{1,38}([.][0-9]{0,30}0*)?|0*[.][0-9]{1,30}0*)$"
        plain = "0*[0-9]{1,38}([.][0-9]*)?|0*[.][0-9]+"
        powered = "(0*[0-9]{1,30}([.][0-9]{0,30})?|0*[.][0-9]{1,30})[eE][-+]?[0-9]{1,3}"
        return f"^[-+]?({plain}|{powered})$"

    def _float(self, column: Column, how: How) -> str:
        if column.type.family is Family.TEXT:
            value = self._float_from_text(column)
        elif column.type.family is Family.NUMBER:
            value = f"({self.quote(column.name)} + 0e0)"
        else:
            value = _double(column)
        # A plain FLOAT has 6 digits already. One declared as FLOAT(7,3) can give out more.
        plain = column.type.six_digits and "(" not in column.type.native
        return _six_digits(value) if how.six_digits and not plain else value

    def _float_from_text(self, column: Column) -> str:
        value = self._bare_text(column)
        number = f"({value} + 0e0)"
        # Too large a number becomes the largest double, so that one can't be trusted.
        return (
            f"CASE WHEN {_matches(value, _FLOAT_TEXT, '-0-9.+eE')} "
            f"THEN CASE WHEN ABS({number}) < {_LARGEST_DOUBLE} THEN {number} END END"
        )

    def _time(self, column: Column) -> str:
        name = self.quote(column.name)
        stored = column.type.family
        if stored is Family.TEXT:
            value = self._bare_text(column)
            return f"CASE WHEN {_matches(value, _TIME_TEXT, '0-9:.')} THEN {_time_of_text(value, 1)} END"
        if column.type.instant:
            return f"MOD({_unix_micros(name)}, {_DAY})"
        if stored is Family.TIMESTAMP:
            usable = _real_date(name)
        else:
            usable = f"{name} >= TIME '00:00:00' AND {name} < TIME '24:00:00'"
        return f"CASE WHEN {usable} THEN {_time_of_day(name)} END"

    def _timestamp(self, column: Column, how: How) -> str:
        name = self.quote(column.name)
        stored = column.type.family
        if stored is Family.TEXT:
            return self._timestamp_from_text(column, how)
        if stored is Family.DATE:
            return f"CASE WHEN {_real_date(name)} THEN DATEDIFF({name}, {_EPOCH}) * {_DAY} END"
        if column.type.instant:
            if how.time_zone:
                raise DQParityError(
                    f"{column.name} is a TIMESTAMP, which can't be read in {how.time_zone}. Leave time_zone out."
                )
            return _unix_micros(name)
        return f"CASE WHEN {_real_date(name)} THEN TIMESTAMPDIFF(MICROSECOND, {_EPOCH}, {name}) END"

    def _timestamp_from_text(self, column: Column, how: How) -> str:
        """Text with an offset is an instant. Text without one is already a clock reading in the zone.

        With needs_offset it can't be told which zone that is, so it gives NULL.
        """
        value = self._bare_text(column)
        # The length of the offset: "Z", "+05:30" or "+0530".
        size = f"CASE WHEN RIGHT({value}, 1) = 'Z' THEN 1 WHEN LEFT(RIGHT({value}, 3), 1) = ':' THEN 6 ELSE 5 END"
        clock = f"RTRIM(LEFT({value}, CHAR_LENGTH({value}) - {size}))"
        tail = f"RIGHT({value}, {size})"
        minutes = f"{_number(f'SUBSTRING({tail}, 2, 2)')} * 60 + {_number(f'RIGHT({tail}, 2)')}"
        offset = (
            f"CASE WHEN RIGHT({value}, 1) = 'Z' THEN 0 "
            f"ELSE IF(LEFT({tail}, 1) = '-', -60000000, 60000000) * ({minutes}) END"
        )
        utc = f"({_clock_of_text(clock)} - {offset})"
        if how.time_zone:
            # NULL for a zone the server has no tables for. It is reported, not guessed.
            moment = f"TIMESTAMPADD(MICROSECOND, {utc}, TIMESTAMP '1970-01-01 00:00:00')"
            zoned = f"CONVERT_TZ({moment}, '+00:00', {self.literal(how.time_zone)})"
            read = (
                f"CASE WHEN {utc} BETWEEN {_FIRST_ZONED} AND {_LAST_ZONED} "
                f"THEN TIMESTAMPDIFF(MICROSECOND, {_EPOCH}, {zoned}) END"
            )
        else:
            read = f"CASE WHEN {utc} BETWEEN {_FIRST_INSTANT} AND {_LAST_INSTANT} THEN {utc} END"
        branches = f"WHEN {_matches(value, _INSTANT_TEXT, '-0-9:.TZ+ ')} THEN {read}"
        if not how.needs_offset:
            branches += f" WHEN {_matches(value, _CLOCK_TEXT, '-0-9:.T ')} THEN {_clock_of_text(value)}"
        return f"CASE {branches} END"

    def _can_fail(self, field: Field) -> bool:
        """Whether converting the value can give NULL for a value that isn't NULL."""
        column, how = field
        stored = column.type.family
        if stored is Family.TEXT:
            return how.family not in (Family.TEXT, Family.GUID)
        if stored in _TEMPORAL:
            return True
        if how.family is not Family.NUMBER:
            return False
        return stored is Family.FLOAT or self._may_overflow(column, how.scale)

    def _converted(self, field: Field) -> str:
        """The comparison text in utf8mb4, NULL where `typed` is."""
        column, how = field
        name = self.quote(column.name)
        match how.family:
            case Family.NUMBER:
                native = column.type.native.lower()
                if how.scale == 0 and _type_name(native) in _WHOLE_BITS and "zerofill" not in native:
                    return f"CONVERT(CAST({name} AS CHAR) USING utf8mb4)"
                value = f"CAST({self.typed(field)} AS CHAR)"
                if how.scale > _MAX_DECIMALS:
                    value = f"RPAD({value}, CHAR_LENGTH({value}) + {how.scale - _MAX_DECIMALS}, '0')"
                return f"CONVERT({value} USING utf8mb4)"
            case Family.BOOLEAN | Family.DATE | Family.TIMESTAMP | Family.TIME:
                return f"CONVERT(CAST({self.typed(field)} AS CHAR) USING utf8mb4)"
            case Family.BINARY:
                return f"CONVERT(HEX({name}) USING utf8mb4)"
            case Family.FLOAT:
                return self._float_bits(self.typed(field))
        return self.typed(field)

    def _original(self, column: Column) -> str:
        """The value as stored, for a value that couldn't be converted."""
        if column.type.family is Family.TEXT:
            return self._chars(column)
        if column.type.family is Family.FLOAT:
            return self._float_bits(_double(column))
        return f"CONVERT(CAST({self.quote(column.name)} AS CHAR) USING utf8mb4)"

    def _float_bits(self, value: str) -> str:
        """Exponent and signed 53-bit whole number, worked out from the value."""
        size = f"ABS({value})"
        guess = f"LEAST(FLOOR(LOG2({size})), 1023)"  # POW(2, 1024) is an error
        ratio = f"({size} / POW(2, {guess}))"  # LOG2 can round across a power of two
        exponent = f"CAST({guess} + CASE WHEN {ratio} >= 2 THEN 1 WHEN {ratio} < 1 THEN -1 ELSE 0 END AS SIGNED)"
        mantissa = f"CAST({size} / POW(2, {exponent}) * 4503599627370496e0 AS SIGNED)"
        return (
            f"CONVERT(CASE WHEN {value} IS NULL THEN NULL WHEN {size} < 2.2250738585072014e-308 THEN '0' "
            f"ELSE CONCAT(CAST({exponent} AS CHAR), IF({value} < 0, ':-', ':'), CAST({mantissa} AS CHAR)) END "
            "USING utf8mb4)"
        )

    def _row_text(self, fields: Sequence[Field]) -> str:
        if not fields:
            return "_utf8mb4 X''"
        pieces = []
        for field in fields:
            name = self.quote(field.column.name)
            pieces.append(f"IFNULL({self.text(field)}, IF({name} <=> NULL, {_NULL}, {_overflow(name)}))")
        joined = f"CONCAT_WS({_SEPARATOR}, {', '.join(pieces)})"
        return f"IFNULL({joined}, {_overflow(self.quote(fields[0].column.name))})"

    def _hash(self, text: str) -> str:
        return f"SHA2(CONVERT({text} USING {_CHARSETS[self.encoding]}), 256)"

    def _hashed_rows(
        self,
        relation: Relation,
        keys: Sequence[Field],
        fields: Sequence[Field],
        where: str | None = None,
        extra: str = "",
    ) -> str:
        if keys or extra:
            return super()._hashed_rows(relation, keys, fields, where, extra)
        # For buckets_query without keys, both hashes are the same one. The server merges a subquery into the query
        # around it and then calculates that hash twice for every row. A LIMIT stops that. With keys, and in
        # hashes_query, merging is faster: the row hash is then only calculated for the rows that need it.
        once = self._select_hashed({"kh": self._hash(self._row_text(fields))}, "", relation, where)
        return f"SELECT kh, kh AS rh FROM ({once} LIMIT 18446744073709551615) AS o"

    def _bucket(self, key_hash: str, buckets: int) -> str:
        # Not "%", which MariaDB refuses in sql_mode ORACLE.
        return f"MOD(CAST(CONV(LEFT({key_hash}, 4), 16, 10) AS UNSIGNED), {int(buckets)})"

    def _hash_number(self, row_hash: str) -> str:
        return f"CAST(CONV(LEFT({row_hash}, 14), 16, 10) AS UNSIGNED)"

    def _hex(self, hash_column: str) -> str:
        return hash_column

    def _hash_literal(self, digits: str) -> str:
        return f"'{digits}'"

    def _is_chosen(self, bucket: str, buckets: int, chosen: Sequence[int]) -> str:
        # A character for each bucket: an IN list is compared entry by entry, which calculates the hash again.
        mask = ["0"] * buckets
        for number in chosen:
            mask[number] = "1"
        return f"SUBSTRING('{''.join(mask)}', {bucket} + 1, 1) = '1'"

    def _big_integer(self, value: str) -> str:
        return f"CAST({value} AS SIGNED)"

    def _exact(self, number: str) -> str:
        return f"CAST({number} AS CHAR)"

    def _length(self, typed: str, family: Family) -> str:
        if family is Family.TEXT and self.encoding == "utf-16le":
            return f"OCTET_LENGTH(CONVERT({typed} USING utf16le)) DIV 2"
        return f"OCTET_LENGTH({typed})"
