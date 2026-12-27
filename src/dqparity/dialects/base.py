"""The queries both engines share. The dialects fill in how each engine writes the parts."""

from __future__ import annotations

import copy
import re
from abc import ABC, abstractmethod
from collections.abc import Mapping, Sequence
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from typing import Self

from ..model import Column, ColumnType, Encoding, Family, Field, How, Metric, Relation

_TYPE = re.compile(r"\s*([a-z0-9_]+)\s*(?:\(\s*(max|\d+)\s*(?:,\s*(\d+)\s*)?\))?\s*", re.IGNORECASE)

WHOLE_NUMBERS = frozenset({"tinyint", "smallint", "int", "bigint"})


def split_type(native: str) -> tuple[str, list[str]]:
    """The lower-case name and arguments of a type such as "decimal(9,2)". The name is "" for anything else."""
    match = _TYPE.fullmatch(native)
    if match is None:
        return "", []
    return match[1].lower(), [argument.lower() for argument in match.groups()[1:] if argument is not None]


def decimal_type(native: str, precision: int, scale: int) -> ColumnType:
    """A NUMBER type with the given precision and scale."""
    return ColumnType(Family.NUMBER, native, scale=scale, whole_max=10 ** (precision - scale) - 1)


def is_whole_number(field: Field) -> bool:
    """Whether the column is an integer compared without decimals, which converts to text directly."""
    return field.how.scale == 0 and split_type(field.column.type.native)[0] in WHOLE_NUMBERS


def can_fail(field: Field) -> bool:
    """Whether converting the value can give NULL for a value that isn't NULL."""
    stored, compared = field.column.type.family, field.how.family
    if stored is Family.TEXT:
        return compared not in (Family.TEXT, Family.GUID)
    return stored is Family.FLOAT and compared is Family.NUMBER


class Dialect(ABC):
    """Builds the SQL for one engine."""

    name: str
    encodings: tuple[Encoding, ...] = ("utf-16le", "utf-8")  # those the engine can hash text in
    encoding: Encoding = "utf-16le"
    _count: str  # the counting function that can't overflow

    def using(self, encoding: Encoding) -> Self:
        """The same dialect, hashing and measuring text in this encoding."""
        if encoding not in self.encodings:
            raise ValueError(f"{self.name} can't hash text as {encoding}.")
        other = copy.copy(self)
        other.encoding = encoding
        return other

    @abstractmethod
    def quote(self, name: str) -> str:
        """A name quoted so that any character in it is safe."""

    @abstractmethod
    def parse_type(self, native: str) -> ColumnType:
        """What the engine's type name means."""

    @abstractmethod
    def typed(self, field: Field) -> str:
        """The value in a native type, for sums, minimums and maximums."""

    @abstractmethod
    def text(self, field: Field) -> str:
        """The comparison text of the value. NULL stays NULL."""

    @abstractmethod
    def literal(self, value: str | datetime | date | Decimal) -> str:
        """A constant. A datetime with an offset is an instant, one without is a clock reading."""

    @abstractmethod
    def _row_text(self, fields: Sequence[Field]) -> str:
        """The comparison texts of the fields as one string."""

    @abstractmethod
    def _hash(self, text: str) -> str:
        """SHA-256 of the text in `encoding`."""

    @abstractmethod
    def _bucket(self, key_hash: str, buckets: int) -> str:
        """The bucket a key hash belongs to."""

    @abstractmethod
    def _hash_number(self, row_hash: str) -> str:
        """The first seven bytes of a row hash as a number that can be summed without overflow."""

    @abstractmethod
    def _hex(self, hash_column: str) -> str:
        """A hash as hex text."""

    @abstractmethod
    def _hash_literal(self, digits: str) -> str:
        """A hash given in hex, as a constant comparable with _hash."""

    @abstractmethod
    def _length(self, typed: str, family: Family) -> str:
        """Length of a text value in `encoding` (UTF-16 units or UTF-8 bytes), or bytes of a binary value."""

    def before(self, column: Column, value: datetime | date | Decimal) -> str:
        """Rows before the cut-off. Rows without a value are still checked."""
        if column.type.family is Family.TEXT and isinstance(value, date):
            micros = self.typed(Field(column, How(Family.TIMESTAMP)))
            return f"({micros} < {_epoch_micros(value)} OR {micros} IS NULL)"
        name = self.quote(column.name)
        return f"({name} < {self.literal(value)} OR {name} IS NULL)"

    def since(self, column: Column, value: datetime | date | Decimal) -> str:
        """Rows that changed at or after the cut-off."""
        if column.type.family is Family.TEXT and isinstance(value, date):
            return f"{self.typed(Field(column, How(Family.TIMESTAMP)))} >= {_epoch_micros(value)}"
        return f"{self.quote(column.name)} >= {self.literal(value)}"

    def totals_query(self, relation: Relation, metrics: Sequence[Metric], where: str | None = None) -> str:
        """One row with one column per metric, in order."""
        columns = ", ".join(f"{self._metric(metric)} AS m{index}" for index, metric in enumerate(metrics))
        return f"SELECT {columns} FROM {self._source(relation)}{self._where(relation, where)}"

    def buckets_query(
        self,
        relation: Relation,
        keys: Sequence[Field],
        fields: Sequence[Field],
        buckets: int,
        where: str | None = None,
    ) -> str:
        """(bucket, rows, checksum) for every bucket that has rows."""
        hashed = self._hashed_rows(relation, keys, fields, where)
        parts = (
            f"SELECT {self._bucket('kh', buckets)} AS bucket, {self._hash_number('rh')} AS part FROM ({hashed}) AS h"
        )
        return (
            f"SELECT bucket, {self._count}(*) AS row_count, SUM(part) AS checksum FROM ({parts}) AS b GROUP BY bucket"
        )

    def hashes_query(
        self,
        relation: Relation,
        keys: Sequence[Field],
        fields: Sequence[Field],
        buckets: int,
        chosen: Sequence[int],
        in_window: str | None = None,
    ) -> str:
        """(key_hash, row_hash, in_window) for the rows in the chosen buckets, inside the window or not."""
        flag = "1" if in_window is None else f"CASE WHEN ({in_window}\n) THEN 1 ELSE 0 END"
        hashed = self._hashed_rows(relation, keys, fields, extra=f", {flag} AS in_window")
        wanted = self._is_chosen(self._bucket("kh", buckets), buckets, chosen)
        return (
            f"SELECT {self._hex('kh')} AS key_hash, {self._hex('rh')} AS row_hash, in_window "
            f"FROM ({hashed}) AS h WHERE {wanted}"
        )

    def values_query(
        self, relation: Relation, keys: Sequence[Field], fields: Sequence[Field], key_hashes: Sequence[str]
    ) -> str:
        """(key_hash, comparison text of each field) for the rows with these key hashes."""
        texts = "".join(f", {self.text(field)} AS c{index}" for index, field in enumerate(fields))
        inner = self._select_hashed({"kh": self._hash(self._row_text(keys or fields))}, texts, relation)
        names = "".join(f", c{index}" for index in range(len(fields)))
        # Through bytes, so that nothing but hex can reach the query.
        wanted = self._among("kh", [self._hash_literal(bytes.fromhex(key).hex()) for key in key_hashes])
        return f"SELECT {self._hex('kh')} AS key_hash{names} FROM ({inner}) AS h WHERE {wanted}"

    def repeats_query(self, relation: Relation, keys: Sequence[Field], where: str | None = None) -> str:
        """One row: how many keys repeat, the rows that have them, and a checksum of those keys."""
        hashed = self._select_hashed({"kh": self._hash(self._row_text(keys))}, "", relation, where)
        groups = f"SELECT kh, {self._count}(*) AS n FROM ({hashed}) AS h GROUP BY kh HAVING {self._count}(*) > 1"
        return (
            f"SELECT {self._count}(*) AS repeated_keys, SUM(n) AS repeated_rows, "
            f"SUM({self._hash_number('kh')}) AS checksum FROM ({groups}) AS g"
        )

    def most_repeated_query(
        self, relation: Relation, keys: Sequence[Field], shown: Sequence[Field], most: int, where: str | None = None
    ) -> str:
        """(key_hash, rows, comparison text of each shown field) for the keys that repeat most."""
        texts = "".join(f", {self.text(field)} AS c{index}" for index, field in enumerate(shown))
        inner = self._select_hashed({"kh": self._hash(self._row_text(keys))}, texts, relation, where)
        # Rows with the same hash have the same texts, so that any of them will do.
        same = "".join(f", MIN(c{index}) AS c{index}" for index in range(len(shown)))
        return self._first(
            f"{self._hex('kh')} AS key_hash, {self._count}(*) AS n{same} FROM ({inner}) AS h "
            f"GROUP BY kh HAVING {self._count}(*) > 1",
            "n DESC, key_hash",
            most,
        )

    def repeat_counts_query(
        self, relation: Relation, keys: Sequence[Field], key_hashes: Sequence[str], where: str | None = None
    ) -> str:
        """(key_hash, rows) for these key hashes."""
        inner = self._select_hashed({"kh": self._hash(self._row_text(keys))}, "", relation, where)
        wanted = self._among("kh", [self._hash_literal(bytes.fromhex(key).hex()) for key in key_hashes])
        named = f"{self._hex('kh')} AS key_hash, {self._count}(*) AS n"
        return f"SELECT {named} FROM ({inner}) AS h WHERE {wanted} GROUP BY kh"

    def _first(self, selected: str, order: str, most: int) -> str:
        """The first rows of a query, which is given without its SELECT."""
        return f"SELECT {selected} ORDER BY {order} LIMIT {int(most)}"

    def _is_chosen(self, bucket: str, buckets: int, chosen: Sequence[int]) -> str:
        """Whether the bucket, one of `buckets`, is one of the chosen."""
        return f"{bucket} IN ({', '.join(str(int(number)) for number in chosen)})"

    def _among(self, value: str, literals: Sequence[str]) -> str:
        """Whether the value is one of the constants."""
        return f"{value} IN ({', '.join(literals)})"

    def _hashed_rows(
        self,
        relation: Relation,
        keys: Sequence[Field],
        fields: Sequence[Field],
        where: str | None = None,
        extra: str = "",
    ) -> str:
        """The key hash (kh) and row hash (rh) of every row. Without keys the whole row is the key."""
        row_hash = self._hash(self._row_text(fields))
        key_hash = self._hash(self._row_text(keys)) if keys else row_hash
        return self._select_hashed({"kh": key_hash, "rh": row_hash}, extra, relation, where)

    def _select_hashed(
        self, hashes: Mapping[str, str], columns: str, relation: Relation, where: str | None = None
    ) -> str:
        """The hashes under their names, then the other columns, for every row."""
        named = ", ".join(f"{hashed} AS {name}" for name, hashed in hashes.items())
        return f"SELECT {named}{columns} FROM {self._source(relation)}{self._where(relation, where)}"

    def _metric(self, metric: Metric) -> str:
        if metric.field is None:
            return f"{self._count}(*)"
        family = metric.field.how.family
        match metric.kind:
            case "nulls":
                # On the column itself: text that can't be converted isn't NULL.
                return f"{self._count}(*) - {self._count_values(metric.field.column)}"
            case "sum" if family is Family.BOOLEAN:
                return f"SUM({self._big_integer(self.typed(metric.field))})"
            case "sum" | "min" | "max":
                value = f"{metric.kind.upper()}({self.typed(metric.field)})"
                return self._exact(value) if family is Family.NUMBER else value
            case "length":
                return f"SUM({self._length(self.typed(metric.field), family)})"
        raise ValueError(f"Unknown metric {metric.kind!r}.")

    def _big_integer(self, value: str) -> str:
        """A small whole number in a type whose sum can't overflow."""
        return f"CAST({value} AS BIGINT)"

    def _exact(self, number: str) -> str:
        """A decimal result in a form that every way to query brings back with all its digits."""
        return number

    def _count_values(self, column: Column) -> str:
        return f"{self._count}({self.quote(column.name)})"

    def _mark_failed(self, column: Column, typed: str, marked: str, text: str) -> str:
        """The marked original where conversion failed, so that it can't pass for NULL."""
        return f"CASE WHEN {self.quote(column.name)} IS NOT NULL AND {typed} IS NULL THEN {marked} ELSE {text} END"

    def _source(self, relation: Relation) -> str:
        # The line breaks here and in _where keep a trailing "--" comment from swallowing what follows.
        if relation.query is not None:
            return f"({relation.query}\n) AS q"
        assert relation.table is not None
        return ".".join(self.quote(part) for part in relation.table)

    def _where(self, relation: Relation, where: str | None = None) -> str:
        conditions = [f"({condition}\n)" for condition in (relation.filter, where) if condition]
        return f" WHERE {' AND '.join(conditions)}" if conditions else ""


def shared_encoding(source: Dialect, target: Dialect) -> Encoding:
    """What both sides hash text in: UTF-16 with T-SQL, which stores text that way, and UTF-8 otherwise."""
    preferred: tuple[Encoding, ...] = ("utf-16le", "utf-8") if "tsql" in (source.name, target.name) else ("utf-8",)
    return next(name for name in preferred if name in source.encodings and name in target.encodings)


def _epoch_micros(value: datetime | date) -> int:
    """Microseconds from 1970 to a moment, clock reading or day, which is how text is converted."""
    if not isinstance(value, datetime):
        value = datetime(value.year, value.month, value.day)
    epoch = datetime(1970, 1, 1, tzinfo=UTC if value.tzinfo else None)
    return (value - epoch) // timedelta(microseconds=1)


def clock_literal(value: datetime) -> str:
    """ISO text of a datetime to whole seconds, without its offset. An instant is moved to UTC first."""
    if value.tzinfo is not None:
        value = value.astimezone(UTC).replace(tzinfo=None)
    return value.isoformat(timespec="seconds")
