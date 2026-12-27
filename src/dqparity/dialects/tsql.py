"""T-SQL, for SQL Server, Azure SQL, Fabric SQL database and Fabric warehouse."""

from __future__ import annotations

import math
from collections.abc import Mapping, Sequence
from datetime import date, datetime
from decimal import Decimal

from ..errors import DQParityError
from ..model import Column, ColumnType, Family, Field, How, Relation
from .base import Dialect, can_fail, clock_literal, decimal_type, is_whole_number, split_type

_MAX_LENGTH = 4000  # the longest nvarchar(n), and where CONCAT cuts unless an argument is nvarchar(max)
_CONCAT_ARGUMENTS = 254
# Unicode reserves both code points, so real text can't imitate a NULL or a column boundary.
_NULL = "NCHAR(65534)"
_SEPARATOR = "NCHAR(65535)"
_UTF8 = "Latin1_General_100_BIN2_UTF8"
# The types that hold UTF-16 as it is, surrogates without their other half included. xml refuses those.
_UTF16_TYPES = frozenset({"nchar", "nvarchar", "ntext", "sysname"})
_ANY_SURROGATE = "N'%[' + NCHAR(55296) + N'-' + NCHAR(57343) + N']%'"  # half of a pair counts too
_B = "CAST(4503599627370496 AS bigint)"  # 2^52. Without the cast it is a decimal and the division isn't whole

_WHOLE_MAX = {"tinyint": 255, "smallint": 2**15 - 1, "int": 2**31 - 1, "bigint": 2**63 - 1}
_MONEY_WHOLE_MAX = {"money": 922_337_203_685_477, "smallmoney": 214_748}
_PLAIN_FAMILIES = {
    "bit": Family.BOOLEAN,
    "float": Family.FLOAT,
    "real": Family.FLOAT,
    "date": Family.DATE,
    "uniqueidentifier": Family.GUID,
}
_TIMESTAMP_SCALES = {"datetime": 3, "smalldatetime": 0, "datetime2": 7, "datetimeoffset": 7}
_TEXT_TYPES = frozenset({"char", "nchar", "varchar", "nvarchar", "text", "ntext", "xml", "sysname"})
_UNCOUNTABLE = frozenset({"text", "ntext", "image"})  # COUNT refuses them

# What text must look like to be converted. TRY_CAST reads far more: empty text, local forms, and offsets that
# datetime2 and time drop without a word.
_DATE = "[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]"
_MINUTES = "[0-9][0-9]:[0-9][0-9]"
# The offset at the end of a text: its LIKE pattern, its length, and how to write it as +hh:mm.
# "-" comes first inside the brackets: at the end, a binary collation reads "+-" as the start of a range.
_OFFSETS = (
    ("Z", 1, "N'+00:00'"),
    ("[-+][0-9][0-9]:[0-9][0-9]", 6, "RIGHT({value}, 6)"),
    ("[-+][0-9][0-9][0-9][0-9]", 5, "STUFF(RIGHT({value}, 5), 4, 0, N':')"),
)


# False below compatibility level 130, where this cast can miss the nearest float. The server works it out only once.
_CAST_IS_EXACT = "CAST(CAST('46407471254.3' AS decimal(38,22)) AS float) = CAST('46407471254.3' AS float)"


def _nearest_float(number: str) -> str:
    """The float nearest to a decimal. Going through text is always exact, but takes longer."""
    through_text = f"CAST(CONVERT(varchar(50), {number}) AS float)"
    return f"CASE WHEN {_CAST_IS_EXACT} THEN CAST({number} AS float) ELSE {through_text} END"


def _is_time(value: str, seconds: bool = False) -> str:
    """Whether text is hh:mm, hh:mm:ss or hh:mm:ss with up to 7 decimals. `seconds` rules out the first."""
    short = "" if seconds else f"{value} LIKE N'{_MINUTES}' OR "
    # datetime2 and time round an 8th decimal, so it must not get that far.
    return (
        f"({short}{value} LIKE N'{_MINUTES}:[0-9][0-9]' "
        f"OR {value} LIKE N'{_MINUTES}:[0-9][0-9].[0-9]%' AND LEN({value}) <= 16 "
        f"AND SUBSTRING({value}, 10, 7) NOT LIKE N'%[^0-9]%')"
    )


def _is_date_time(value: str, seconds: bool = False) -> str:
    """Whether text is an ISO date and a time."""
    return f"{value} LIKE N'{_DATE}[ T]%' AND {_is_time(f'SUBSTRING({value}, 12, 4000)', seconds)}"


def _sized(length: int | None) -> tuple[str, float]:
    """The nvarchar type for text of at most this many characters, and that bound. None means no limit."""
    if length is None or length > _MAX_LENGTH:
        return "nvarchar(max)", math.inf
    return f"nvarchar({length})", length


class TSql(Dialect):
    """Builds T-SQL."""

    name = "tsql"
    _count = "COUNT_BIG"

    def quote(self, name: str) -> str:
        return "[" + name.replace("]", "]]") + "]"

    def literal(self, value: str | datetime | date | Decimal) -> str:
        if isinstance(value, str):
            return "N'" + value.replace("'", "''") + "'"
        if isinstance(value, datetime):
            if value.tzinfo is None:
                return f"CAST('{clock_literal(value)}' AS datetime2(0))"
            return f"CAST('{clock_literal(value)}+00:00' AS datetimeoffset(0))"
        if isinstance(value, date):
            return f"CAST('{value.isoformat()}' AS date)"
        return format(Decimal(value), "f")

    def parse_type(self, native: str) -> ColumnType:
        name, arguments = split_type(native)
        number = int(arguments[0]) if arguments and arguments[0] != "max" else None
        if name in _WHOLE_MAX:
            return ColumnType(Family.NUMBER, native, whole_max=_WHOLE_MAX[name])
        if name in _MONEY_WHOLE_MAX:
            return ColumnType(Family.NUMBER, native, scale=4, whole_max=_MONEY_WHOLE_MAX[name])
        if name in ("decimal", "numeric"):
            scale = int(arguments[1]) if len(arguments) > 1 else 0
            return decimal_type(native, 18 if number is None else number, scale)
        if name in _PLAIN_FAMILIES:
            return ColumnType(_PLAIN_FAMILIES[name], native)
        if name in _TIMESTAMP_SCALES:
            scale = _TIMESTAMP_SCALES[name] if number is None else number
            offset = name == "datetimeoffset"  # T-SQL knows no IANA zones, so it is read in UTC only
            return ColumnType(Family.TIMESTAMP, native, scale=scale, instant=offset, utc_only=offset)
        if name == "time":
            return ColumnType(Family.TIME, native, scale=7 if number is None else number)
        if name in _TEXT_TYPES:
            length = 128 if name == "sysname" else number
            return ColumnType(Family.TEXT, native, length=length, fixed=name in ("char", "nchar"))
        if name in ("binary", "varbinary", "image"):
            return ColumnType(Family.BINARY, native, length=number)
        if name in ("timestamp", "rowversion"):
            return ColumnType(Family.BINARY, native, length=8)
        return ColumnType(Family.OTHER, native)

    def typed(self, field: Field) -> str:
        column, how = field
        name = self.quote(column.name)
        from_text = column.type.family is Family.TEXT
        match how.family:
            case Family.NUMBER:
                return self._number(column, how.scale)
            case Family.BOOLEAN:
                return self._boolean_from_text(column) if from_text else f"CAST({name} AS int)"
            case Family.DATE:
                return f"DATEDIFF(day, CAST('1970-01-01' AS date), {name})"
            case Family.TIMESTAMP:
                if how.time_zone and column.type.instant:
                    raise DQParityError(
                        f"{column.name} stores instants in SQL, so it can't be read in {how.time_zone}. "
                        "Leave time_zone out."
                    )
                clock = self._timestamp_from_text(column, how) if from_text else self._clock(column)
                return f"DATEDIFF_BIG(microsecond, CAST('1970-01-01' AS datetime2(7)), CAST({clock} AS datetime2(7)))"
            case Family.TIME:
                clock = self._time_from_text(column) if from_text else self._clock(column)
                return f"DATEDIFF_BIG(microsecond, CAST('00:00:00' AS time(7)), CAST({clock} AS time(7)))"
            case Family.TEXT:
                value = self._as_text(column)
                return f"RTRIM({value})" if how.trim else value
            case Family.GUID:
                if from_text:
                    return f"LOWER(RTRIM({self._as_text(column)}))"
                return f"LOWER(CONVERT(nvarchar(36), {name}))"
            case Family.BINARY:
                native = split_type(column.type.native)[0]
                if native in ("timestamp", "rowversion"):
                    return f"CONVERT(binary(8), {name})"
                return f"CAST({name} AS varbinary(max))" if native == "image" else name
            case Family.FLOAT:
                value = f"TRY_CAST({self._filled_text(column)} AS float)" if from_text else f"CAST({name} AS float)"
                # Style 0 writes at most 6 digits.
                return f"CAST(CONVERT(varchar(30), {value}, 0) AS float)" if how.six_digits else value
        raise ValueError(f"{column.name} can't be compared as {how.family.value}.")

    def text(self, field: Field) -> str:
        return self._text_and_longest(field)[0]

    def _text_and_longest(self, field: Field) -> tuple[str, float]:
        """The comparison text and the most characters it can have, which decides how rows are joined."""
        typed = self.typed(field)
        text, longest = self._converted(field, typed)
        if can_fail(field):
            marked, marked_longest = self._marked_original(field.column)
            text = self._mark_failed(field.column, self._converts(field, typed), marked, text)
            longest = max(longest, marked_longest)
        if self.encoding == "utf-8" and split_type(field.column.type.native)[0] in _UTF16_TYPES:
            return self._mark_lone_surrogate(field.column, text), longest + 1
        return text, longest

    def _mark_lone_surrogate(self, column: Column, text: str) -> str:
        """The text with U+FFFE in front when the value holds half a surrogate pair.

        UTF-8 has no form for that. SQL Server writes U+FFFD instead, which the other side may really hold.
        """
        value = self._as_text(column)
        back = f"CAST({self._as_utf8(value, 'varchar(max)')} AS nvarchar(max))"
        return (
            f"CASE WHEN {value} COLLATE Latin1_General_100_BIN2 LIKE {_ANY_SURROGATE} THEN "
            f"CASE WHEN CAST({back} AS varbinary(max)) <> CAST({value} AS varbinary(max)) THEN {_NULL} ELSE N'' END "
            f"ELSE N'' END + {text}"
        )

    def _as_utf8(self, text: str, kind: str) -> str:
        return f"CAST({text} COLLATE {_UTF8} AS {kind})"

    def _converts(self, field: Field, typed: str) -> str:
        """An expression that is NULL when the value can't be converted."""
        column, how = field
        if column.type.family is Family.FLOAT:  # the same limit as typed, and far shorter
            return f"TRY_CAST(CAST({self.quote(column.name)} AS float) AS decimal(38,{how.scale}))"
        return typed

    def _converted(self, field: Field, typed: str) -> tuple[str, float]:
        column, how = field
        match how.family:
            case Family.NUMBER:
                if is_whole_number(field):
                    return f"CONVERT(nvarchar(20), {self.quote(column.name)})", 20
                return f"CONVERT(nvarchar(50), {typed})", 50
            case Family.BOOLEAN:
                return f"CONVERT(nvarchar(1), {typed})", 1
            case Family.DATE:
                return f"CONVERT(nvarchar(12), {typed})", 12
            case Family.TIMESTAMP | Family.TIME:
                return f"CONVERT(nvarchar(20), {typed})", 20
            case Family.TEXT:
                return typed, _sized(column.type.length)[1]
            case Family.GUID:
                return typed, _sized(column.type.length)[1] if column.type.family is Family.TEXT else 36
            case Family.BINARY:
                length = column.type.length
                kind, longest = _sized(None if length is None else 2 * length)
                return f"CONVERT({kind}, {typed}, 2)", longest
            case Family.FLOAT:
                return self._float_bits(typed), 40
        raise ValueError(f"{column.name} can't be compared as {how.family.value}.")

    def _marked_original(self, column: Column) -> tuple[str, float]:
        """ "?" and the value as stored, for a value that couldn't be converted."""
        if column.type.family is Family.FLOAT:
            return f"N'?' + {self._float_bits(f'CAST({self.quote(column.name)} AS float)')}", 41
        length = None if column.type.length is None else column.type.length + 1
        kind, longest = _sized(length)
        return f"N'?' + CAST({self.quote(column.name)} AS {kind})", longest

    def _number(self, column: Column, scale: int) -> str:
        kind = f"decimal(38,{scale})"
        if column.type.family is Family.TEXT:
            return f"TRY_CAST({self._filled_text(column)} AS {kind})"
        if column.type.family is Family.FLOAT:
            return self._float_as_decimal(f"CAST({self.quote(column.name)} AS float)", scale)
        return f"CAST({self.quote(column.name)} AS {kind})"

    def _float_as_decimal(self, value: str, scale: int) -> str:
        """The shortest decimal that reads back as the same float, which is what Spark's cast gives.

        CAST converts the exact binary value, so 123456789012.34 would end in .339996. It is rounded to 15
        significant digits, or to 16 or 17 when fewer don't read back as the float.
        """
        wide = f"TRY_CAST({value} AS decimal(38,{max(scale, 22)}))"
        first_digit = f"CONVERT(int, ISNULL(FLOOR(LOG10(NULLIF(ABS({value}), 0))), 0))"
        r14, r15, r16 = (f"ROUND({wide}, {digits} - {first_digit})" for digits in (14, 15, 16))
        shortest = (
            f"CASE WHEN {_nearest_float(r14)} = {value} THEN {r14} "
            f"WHEN {_nearest_float(r15)} = {value} THEN {r15} ELSE {r16} END"
        )
        large = f"ROUND(TRY_CAST({value} AS decimal(38,{scale})), 16 - {first_digit})"
        return f"CASE WHEN ABS({value}) < 1E15 THEN CAST({shortest} AS decimal(38,{scale})) ELSE {large} END"

    def _as_text(self, column: Column) -> str:
        return f"CAST({self.quote(column.name)} AS {_sized(column.type.length)[0]})"

    def _filled_text(self, column: Column) -> str:
        """Text to convert. TRY_CAST reads empty text as 0, so it has to become NULL first."""
        return f"NULLIF({self._as_text(column)}, N'')"

    def _bare_text(self, column: Column) -> str:
        """Text without the spaces around it, to match against the forms that are converted."""
        # A binary collation, so that LIKE takes "Z" and "T" only as written and [0-9] only as ASCII digits.
        return f"LTRIM(RTRIM({self._as_text(column)})) COLLATE Latin1_General_BIN2"

    def _timestamp_from_text(self, column: Column, how: How) -> str:
        """Text with an offset as the UTC clock reading of that instant, text without one as it reads.

        With a time_zone an offset can't be applied, and with needs_offset text without one can't be trusted to be UTC.
        Such text gives NULL and is reported.
        """
        value = self._bare_text(column)
        branches = []
        for pattern, size, offset in () if how.time_zone else _OFFSETS:
            clock = f"RTRIM(LEFT({value}, LEN({value}) - {size}))"
            joined = f"CONCAT(REPLACE({clock}, N'T', N' '), N' ', {offset.format(value=value)})"
            branches.append(
                f"WHEN {value} LIKE N'%{pattern}' AND {_is_date_time(clock, seconds=True)} "
                f"THEN SWITCHOFFSET(TRY_CAST({joined} AS datetimeoffset(7)), '+00:00')"
            )
        if not how.needs_offset:  # With a "T", datetime2 wants seconds
            branches.append(
                f"WHEN {value} LIKE N'{_DATE}' OR {_is_date_time(value)} "
                f"THEN TRY_CAST(REPLACE({value}, N'T', N' ') AS datetime2(7))"
            )
        return f"CASE {' '.join(branches)} END"

    def _time_from_text(self, column: Column) -> str:
        value = self._bare_text(column)
        return f"CASE WHEN {_is_time(value)} THEN TRY_CAST({value} AS time(7)) END"

    def _boolean_from_text(self, column: Column) -> str:
        """The words Spark reads as booleans. CAST to bit also takes "2" and "-", and not "yes"."""
        value = f"LOWER(LTRIM(RTRIM({self._as_text(column)})))"
        return (
            f"CASE WHEN {value} IN (N'1', N't', N'true', N'y', N'yes') THEN 1 "
            f"WHEN {value} IN (N'0', N'f', N'false', N'n', N'no') THEN 0 END"
        )

    def _clock(self, column: Column) -> str:
        """A date-time or time column as a clock reading, in UTC when it is an instant."""
        name = self.quote(column.name)
        if column.type.instant:
            return f"SWITCHOFFSET({name}, '+00:00')"
        if split_type(column.type.native)[0] == "datetime":
            # datetime counts in 1/300 of a second. Casting straight to datetime2(7) gives .0033333.
            return f"CAST({name} AS datetime2(3))"
        return name

    def _float_bits(self, value: str) -> str:
        """Exponent and signed 53-bit whole number, read from the bytes of the float."""
        bits = f"CONVERT(bigint, CONVERT(binary(8), ABS({value})))"
        return (
            f"CASE WHEN {value} IS NULL THEN NULL WHEN ABS({value}) < 2.2250738585072014E-308 THEN N'0' "
            f"ELSE CONCAT({bits} / {_B} - 1023, N':', CASE WHEN {value} < 0 THEN N'-' ELSE N'' END, "
            f"{bits} % {_B} + {_B}) END"
        )

    def _count_values(self, column: Column) -> str:
        if split_type(column.type.native)[0] in _UNCOUNTABLE:
            return f"COUNT_BIG(CASE WHEN {self.quote(column.name)} IS NOT NULL THEN 1 END)"
        return super()._count_values(column)

    def _row_text(self, fields: Sequence[Field]) -> str:
        rendered = [self._text_and_longest(field) for field in fields]
        if not rendered:
            return "N''"
        longest_row = sum(longest for _, longest in rendered) + len(rendered) - 1
        unlimited = longest_row > _MAX_LENGTH
        items: list[str] = []
        for text, _ in rendered:
            items += [_SEPARATOR, f"ISNULL({text}, {_NULL})"]
        items = items[1:]
        while len(items) > _CONCAT_ARGUMENTS:
            items = [
                self._concat(items[start : start + _CONCAT_ARGUMENTS], unlimited)
                for start in range(0, len(items), _CONCAT_ARGUMENTS)
            ]
        row = self._concat(items, unlimited)
        if self.encoding == "utf-16le":
            return row
        # A UTF-16 unit takes at most 3 bytes in UTF-8.
        return self._as_utf8(row, "varchar(8000)" if 3 * longest_row <= 8000 else "varchar(max)")

    def _concat(self, items: list[str], unlimited: bool) -> str:
        if len(items) == 1:
            return items[0]
        if unlimited:
            items = [f"CAST({items[0]} AS nvarchar(max))", *items[1:]]
        return f"CONCAT({', '.join(items)})"

    def _hash(self, text: str) -> str:
        return f"HASHBYTES('SHA2_256', {text})"

    def _select_hashed(
        self, hashes: Mapping[str, str], columns: str, relation: Relation, where: str | None = None
    ) -> str:
        # Named in a SELECT, a hash is calculated again wherever its name is used: for the bucket, for the checksum,
        # for the output. The MAX of its single value stops that. Each hash has its own, so that a filter on the key
        # hash runs before the row hash is calculated. The table's own columns are in scope too, hence the long name.
        unique = list(dict.fromkeys(hashes.values()))
        applies = "".join(
            f" CROSS APPLY (SELECT MAX(v) AS dqparity_hash FROM (VALUES ({hashed})) AS t(v)) AS dqparity{index}"
            for index, hashed in enumerate(unique)
        )
        named = ", ".join(f"dqparity{unique.index(hashed)}.dqparity_hash AS {name}" for name, hashed in hashes.items())
        return f"SELECT {named}{columns} FROM {self._source(relation)}{applies}{self._where(relation, where)}"

    def _bucket(self, key_hash: str, buckets: int) -> str:
        return f"CONVERT(int, SUBSTRING({key_hash}, 1, 2)) % {int(buckets)}"

    def _first(self, selected: str, order: str, most: int) -> str:
        return f"SELECT TOP ({int(most)}) {selected} ORDER BY {order}"

    def _hash_number(self, row_hash: str) -> str:
        return f"CONVERT(decimal(38,0), CONVERT(bigint, SUBSTRING({row_hash}, 1, 7)))"

    def _is_chosen(self, bucket: str, buckets: int, chosen: Sequence[int]) -> str:
        # A byte for each bucket. A long IN list is slow, and with a join T-SQL reads on one core.
        mask = bytearray(buckets)
        for number in chosen:
            mask[number] = 1
        return f"SUBSTRING(0x{mask.hex()}, {bucket} + 1, 1) = 0x01"

    def _among(self, value: str, literals: Sequence[str]) -> str:
        # A join. For IN with a plain list, T-SQL calculates a hash in `value` again for every entry.
        rows = ", ".join(f"({literal})" for literal in literals)
        return f"{value} IN (SELECT v FROM (VALUES {rows}) AS w(v))"

    def _hex(self, hash_column: str) -> str:
        return f"CONVERT(varchar(64), {hash_column}, 2)"

    def _hash_literal(self, digits: str) -> str:
        return f"0x{digits}"

    def _length(self, typed: str, family: Family) -> str:
        per_item = ""  # DATALENGTH counts bytes
        if family is Family.TEXT:
            if self.encoding == "utf-8":
                typed = self._as_utf8(typed, "varchar(max)")
            else:
                per_item = " / 2"
        return f"CAST(DATALENGTH({typed}){per_item} AS bigint)"

    def _exact(self, number: str) -> str:
        # As text, because a Fabric pipeline fails on a number with more than 28 digits.
        return f"CONVERT(nvarchar(50), {number})"
