"""In-memory sides that answer each query the way the real engines would, so checks run on real data."""

from __future__ import annotations

import copy
import hashlib
import math
import uuid
from collections.abc import Callable, Sequence
from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from decimal import Decimal, InvalidOperation, localcontext
from typing import Any, Self

from dqparity.model import Column, ColumnType, Encoding, Family, Field, How, Metric, Pair, Relation

Row = dict[str, Any]

_EPOCH = datetime(1970, 1, 1)
_MICROSECOND = timedelta(microseconds=1)
_SEPARATOR = "\uffff"
_NULL = "\ufffe"


def pair(name: str, family: Family, *, scale: int = 0, target: str | None = None, **how: Any) -> Pair:
    """A pair of like columns, compared as `family`."""
    column_type = ColumnType(family, family.value, scale=scale)
    return Pair(name, Column(name, column_type), Column(target or name, column_type), How(family, scale=scale, **how))


@dataclass(frozen=True)
class Query:
    kind: str
    keys: Sequence[Field] = ()
    fields: Sequence[Field] = ()
    metrics: Sequence[Metric] = ()
    where: str | None = None
    buckets: int = 1
    chosen: Sequence[int] = ()
    key_hashes: Sequence[str] = ()
    encoding: Encoding = "utf-16le"


class FakeDialect:
    """Records each query and returns a name for it. Conditions are kept as Python predicates."""

    name = "fake"
    encodings: tuple[Encoding, ...] = ("utf-16le", "utf-8")
    encoding: Encoding = "utf-16le"

    def __init__(self) -> None:
        self.queries: dict[str, Query] = {}
        self.conditions: dict[str, Callable[[Row], bool]] = {}

    def using(self, encoding: Encoding) -> Self:
        """The same dialect in another encoding. It keeps sharing the recorded queries."""
        if encoding not in self.encodings:
            raise ValueError(f"{self.name} can't hash text as {encoding}.")
        other = copy.copy(self)
        other.encoding = encoding
        return other

    def _record(self, query: Query) -> str:
        sql = f"{query.kind} {uuid.uuid4().hex}"
        self.queries[sql] = replace(query, encoding=self.encoding)
        return sql

    def before(self, column: Column, value: Any) -> str:
        text = f"{column.name} before {value}"
        self.conditions[text] = lambda row: row[column.name] is None or row[column.name] < value
        return text

    def since(self, column: Column, value: Any) -> str:
        text = f"{column.name} since {value}"
        self.conditions[text] = lambda row: row[column.name] is not None and row[column.name] >= value
        return text

    def totals_query(self, relation: Relation, metrics: Sequence[Metric], where: str | None = None) -> str:
        return self._record(Query("totals", metrics=list(metrics), where=where))

    def buckets_query(
        self,
        relation: Relation,
        keys: Sequence[Field],
        fields: Sequence[Field],
        buckets: int,
        where: str | None = None,
    ) -> str:
        return self._record(Query("buckets", keys, fields, buckets=buckets, where=where))

    def hashes_query(
        self,
        relation: Relation,
        keys: Sequence[Field],
        fields: Sequence[Field],
        buckets: int,
        chosen: Sequence[int],
        in_window: str | None = None,
    ) -> str:
        return self._record(Query("hashes", keys, fields, buckets=buckets, chosen=list(chosen), where=in_window))

    def values_query(
        self, relation: Relation, keys: Sequence[Field], fields: Sequence[Field], key_hashes: Sequence[str]
    ) -> str:
        return self._record(Query("values", keys, fields, key_hashes=list(key_hashes)))


class FakeSide:
    """A table held as a list of dicts.

    `broken` names columns that make any totals query fail, `error` is what they raise, `before_query` can change
    the data or block, and `driver` rewrites result rows the way a particular driver might return them.
    """

    def __init__(
        self,
        rows: Sequence[Row] = (),
        *,
        broken: Sequence[str] = (),
        error: Exception | None = None,
        before_query: Callable[[FakeSide, str], None] | None = None,
        driver: Callable[[str, tuple[Any, ...]], tuple[Any, ...]] | None = None,
    ) -> None:
        self.data = [dict(row) for row in rows]
        self.dialect: Any = FakeDialect()
        self.relation = Relation(table=("fake",))
        self.label = "fake"
        self.version: int | None = None
        self.broken = set(broken)
        self.error = error or RuntimeError("Arithmetic overflow")
        self.before_query = before_query
        self.driver = driver
        self.asked: list[Query] = []

    def columns(self) -> list[Column]:
        return []

    def now(self) -> datetime:
        return _EPOCH

    def close(self) -> None:
        pass

    def rows(self, sql: str) -> list[tuple[Any, ...]]:
        query = self.dialect.queries[sql]
        self.asked.append(query)
        if self.before_query:
            self.before_query(self, query.kind)
        answer: Callable[[Query], list[tuple[Any, ...]]] = getattr(self, f"_{query.kind}")
        found = answer(query)
        return [self.driver(query.kind, row) for row in found] if self.driver else found

    def _selected(self, where: str | None) -> list[Row]:
        return [row for row in self.data if where is None or self.dialect.conditions[where](row)]

    def _totals(self, query: Query) -> list[tuple[Any, ...]]:
        if any(metric.field and metric.field.column.name in self.broken for metric in query.metrics):
            raise self.error
        rows = self._selected(query.where)
        return [tuple(_aggregate(metric, rows, query.encoding) for metric in query.metrics)]

    def _buckets(self, query: Query) -> list[tuple[Any, ...]]:
        found: dict[int, list[int]] = {}
        for row in self._selected(query.where):
            key_hash, row_hash = _hashes(row, query)
            totals = found.setdefault(_bucket(key_hash, query.buckets), [0, 0])
            totals[0] += 1
            totals[1] += int(row_hash[:14], 16)
        return [(bucket, *totals) for bucket, totals in found.items()]

    def _hashes(self, query: Query) -> list[tuple[Any, ...]]:
        inside = self.dialect.conditions[query.where] if query.where else lambda row: True
        found = [(*_hashes(row, query), int(inside(row))) for row in self.data]
        return [row for row in found if _bucket(row[0], query.buckets) in query.chosen]

    def _values(self, query: Query) -> list[tuple[Any, ...]]:
        found = []
        for row in self.data:
            key_hash = _hashes(row, query)[0]
            if key_hash in query.key_hashes:
                found.append((key_hash, *(_text(field, row) for field in query.fields)))
        return found


def _sha(texts: Sequence[str | None], encoding: Encoding) -> str:
    joined = _SEPARATOR.join(_NULL if text is None else text for text in texts)
    return hashlib.sha256(joined.encode(encoding)).hexdigest()


def _hashes(row: Row, query: Query) -> tuple[str, str]:
    row_hash = _sha([_text(field, row) for field in query.fields], query.encoding)
    if not query.keys:
        return row_hash, row_hash
    return _sha([_text(field, row) for field in query.keys], query.encoding), row_hash


def _bucket(key_hash: str, buckets: int) -> int:
    return int(key_hash[:4], 16) % buckets


def _typed(field: Field, value: Any) -> Any:
    """The value as the engine would convert it, or None when it can't."""
    how = field.how
    if value is None:
        return None
    match how.family:
        case Family.NUMBER:
            try:
                with localcontext() as context:
                    context.prec = 80
                    number = Decimal(str(int(value) if isinstance(value, bool) else value))
                    return number.quantize(Decimal(1).scaleb(-how.scale))
            except InvalidOperation:
                return None
        case Family.BOOLEAN:
            return int(value)
        case Family.FLOAT:
            return float(value)
        case Family.DATE:
            return (value - _EPOCH.date()).days
        case Family.TIMESTAMP:
            return (value - _EPOCH) // _MICROSECOND
        case Family.TIME:
            return (datetime.combine(_EPOCH, value) - _EPOCH) // _MICROSECOND
        case Family.TEXT:
            return value.rstrip(" ") if how.trim else value
        case Family.GUID:
            return value.lower()
        case _:
            return value


def _text(field: Field, row: Row) -> str | None:
    value = row[field.column.name]
    if value is None:
        return None
    typed = _typed(field, value)
    if typed is None:
        return f"?{value}"
    if field.how.family is Family.FLOAT:
        return float_text(typed)
    if isinstance(typed, bytes):
        return typed.hex().upper()
    if isinstance(typed, Decimal):
        return f"{typed:f}"
    return str(typed)


def float_text(value: float) -> str:
    """The design's exact-bits text: `exponent:m` with the sign on m."""
    if math.isnan(value):
        return "NaN"
    if math.isinf(value):
        return "-Infinity" if value < 0 else "Infinity"
    if abs(value) < 2.2250738585072014e-308:
        return "0"
    mantissa, exponent = math.frexp(value)
    return f"{exponent - 1}:{int(mantissa * 2**53)}"


def _aggregate(metric: Metric, rows: list[Row], encoding: Encoding) -> Any:
    field = metric.field
    if field is None:
        return len(rows)
    raw = [row[field.column.name] for row in rows]
    if metric.kind == "nulls":
        return sum(value is None for value in raw)
    values = [typed for typed in (_typed(field, value) for value in raw) if typed is not None]
    if not values:
        return None
    if metric.kind == "length":
        unit = 2 if encoding == "utf-16le" else 1  # UTF-16 units or UTF-8 bytes
        return sum(len(value) if isinstance(value, bytes) else len(value.encode(encoding)) // unit for value in values)
    if metric.kind == "sum":
        with localcontext() as context:
            context.prec = 80
            return sum(values[1:], values[0])
    return min(values) if metric.kind == "min" else max(values)
