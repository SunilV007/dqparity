"""The types shared by all modules."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field, fields, is_dataclass
from datetime import date, datetime, time, timedelta
from decimal import Decimal, localcontext
from enum import Enum
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal, NamedTuple, Protocol

from .errors import CheckFailed

if TYPE_CHECKING:
    from .dialects.base import Dialect


Encoding = Literal["utf-16le", "utf-8"]  # how both sides turn text into the bytes they hash


class Status(str, Enum):  # noqa: UP042 - StrEnum would change str()
    """Outcome of a check, a table or a run."""

    PASS = "pass"
    WARN = "warn"
    ERROR = "error"
    FAIL = "fail"

    @classmethod
    def worst(cls, statuses: Iterable[Status]) -> Status:
        """The most serious of the statuses, or PASS when there are none."""
        order = list(cls)
        return max(statuses, key=order.index, default=cls.PASS)


class Family(str, Enum):  # noqa: UP042
    """Kind of value a column holds, whatever each engine calls it."""

    NUMBER = "number"
    FLOAT = "float"
    BOOLEAN = "boolean"
    DATE = "date"
    TIMESTAMP = "timestamp"
    TIME = "time"
    TEXT = "text"
    GUID = "guid"
    BINARY = "binary"
    OTHER = "other"


@dataclass(frozen=True)
class ColumnType:
    """A column's type in terms both engines share."""

    family: Family
    native: str
    scale: int = 0
    whole_max: int | None = None
    length: int | None = None
    fixed: bool = False
    instant: bool = False
    utc_only: bool = False  # an instant that its engine can't read in a named time zone
    six_digits: bool = False  # MySQL's FLOAT: its server never gives out more significant digits
    widened: bool = False  # holds more than the source's values need: a copy's type, or a Spark string
    untyped: bool = False  # from Power Query, which gives every date as a date-time


@dataclass(frozen=True)
class Column:
    """A column of a table or query."""

    name: str
    type: ColumnType
    nullable: bool = True


@dataclass(frozen=True)
class Relation:
    """What one side reads: a table, a query, the source part of a Copy activity, or a Power Query expression."""

    table: tuple[str, ...] | None = None
    query: str | None = None
    filter: str | None = None
    version: int | None = None
    copy: Mapping[str, Any] | None = None  # source, translator and enableStaging of a Copy activity
    power_query: str | None = None

    @property
    def what(self) -> str:
        """A short name of what is read."""
        if self.table:
            return ".".join(self.table)
        if self.copy is not None:
            return copy_label(self.copy)
        return "power query" if self.power_query is not None else "query"


def copy_label(copy: Mapping[str, Any]) -> str:
    """What a Copy's source reads, such as "DelimitedText sales/orders.csv"."""
    source = copy.get("source") or {}
    dataset = source.get("datasetSettings") or {}
    properties = dataset.get("typeProperties") or {}
    location = properties.get("location") or {}
    names = (
        location.get("container") or location.get("fileSystem") or location.get("bucketName"),
        location.get("folderPath"),
        location.get("fileName"),
    )
    path = "/".join(str(name) for name in names if name)
    path = path or str(properties.get("table") or properties.get("tableName") or properties.get("collectionName") or "")
    kind = str(source.get("type") or "copy").removesuffix("Source")
    return f"{kind} {path}".rstrip()


@dataclass(frozen=True)
class How:
    """How both sides of a pair become comparable."""

    family: Family
    scale: int = 0
    trim: bool = False
    time_zone: str | None = None
    needs_offset: bool = False  # TIMESTAMP only: text without an offset can't be converted
    six_digits: bool = False  # FLOAT only: compared to 6 significant digits


class Field(NamedTuple):
    """One side of a pair, as the dialects see it."""

    column: Column
    how: How


@dataclass(frozen=True)
class Pair:
    """A source column and the target column it is compared with."""

    name: str
    source: Column
    target: Column
    how: How

    @property
    def source_field(self) -> Field:
        return Field(self.source, self.how)

    @property
    def target_field(self) -> Field:
        return Field(self.target, self.how)


@dataclass(frozen=True)
class Pairing:
    """The result of matching source columns with target columns."""

    pairs: tuple[Pair, ...]
    missing: tuple[Column, ...]
    extra: tuple[Column, ...]
    not_compared: tuple[tuple[str, str], ...]

    def find(self, name: str) -> Pair | None:
        """The pair with this source name, or failing that this target name, ignoring case."""
        wanted = name.casefold()
        by_source = (pair for pair in self.pairs if pair.source.name.casefold() == wanted)
        by_target = (pair for pair in self.pairs if pair.target.name.casefold() == wanted)
        return next(by_source, None) or next(by_target, None)


MetricKind = Literal["rows", "sum", "min", "max", "nulls", "length"]


@dataclass(frozen=True)
class Metric:
    """One aggregate to read from a side."""

    kind: MetricKind
    field: Field | None = None


@dataclass(frozen=True)
class Tolerance:
    """How far a target number may be from the source number."""

    absolute: Decimal = Decimal(0)
    percent: Decimal = Decimal(0)

    def allows(self, source: int | float | Decimal | None, target: int | float | Decimal | None) -> bool:
        """Whether the target is close enough. Two empty values are equal."""
        if source is None or target is None:
            return source is None and target is None
        with localcontext() as context:
            context.prec = 100  # the default 28 digits would round decimal(38) values
            first, second = Decimal(str(source)), Decimal(str(target))
            if first.is_nan() or second.is_nan():
                return first.is_nan() and second.is_nan()
            if first.is_infinite() or second.is_infinite():
                return first == second
            return abs(first - second) <= max(self.absolute, abs(first) * self.percent / 100)

    def __str__(self) -> str:
        value = self.percent or self.absolute
        text = f"{value:f}"
        if "." in text:
            text = text.rstrip("0").rstrip(".")
        return f"{text}%" if self.percent else text


@dataclass(frozen=True)
class SideSpec:
    """One side of a table as configured."""

    relation: Relation
    connection: str | None = None


@dataclass(frozen=True)
class CutoffSpec:
    """Leaves out rows newer than a moment, so a running load doesn't count as a difference."""

    source_column: str
    target_column: str
    lag: timedelta | None = None
    at: datetime | date | Decimal | None = None


# Everything a run can validate, by the names that `metrics` takes, and the check that each belongs to.
TOTALS = ("nulls", "sum", "min", "max", "text_length")
METRICS: dict[str, str] = {
    "schema": "schema",
    "row_count": "row_count",
    "duplicates": "duplicates",
    **dict.fromkeys(TOTALS, "totals"),
    "rows": "rows",
}


@dataclass(frozen=True)
class CheckSpec:
    """One check as configured."""

    kind: Literal["schema", "row_count", "duplicates", "totals", "rows"]
    severity: Status = Status.FAIL
    tolerance: Tolerance = Tolerance()
    columns: tuple[str, ...] | None = None
    sample: int = 100
    max_rows: int = 200_000
    types: Literal["fail", "warn", "ignore"] | None = None
    extra_columns: Literal["fail", "warn", "ignore"] = "ignore"
    metrics: tuple[str, ...] | None = None  # totals only: which of TOTALS; None means all


@dataclass(frozen=True)
class PartSpec:
    """One source of a table that is made from several."""

    name: str
    relation: Relation
    columns: Mapping[str, str] = field(default_factory=dict)  # as in ExpectSpec, over this source's columns
    where: tuple[tuple[str, str], ...] = ()


@dataclass(frozen=True)
class JoinSpec:
    """A table whose columns are put beside the input's, under a name."""

    name: str
    relation: Relation
    on: str
    how: Literal["left", "inner"] = "left"
    where: tuple[tuple[str, str], ...] = ()  # which of its rows are used
    many: bool = False  # several matches for one row are meant


@dataclass(frozen=True)
class HistorySpec:
    """The columns of a history table that say when each version was valid."""

    start: str
    end: str
    current: str | None = None  # a column that is true or 1 for the current version, or a condition
    current_is_column: bool = True
    no_end: date | None = None  # what stands for "no end" besides NULL; from the year 9999 on when left out
    step_sql: str | None = None  # how long after a version's end the next one starts, as a Spark interval
    gaps: Literal["fail", "warn", "ignore"] = "fail"


@dataclass(frozen=True)
class ExpectSpec:
    """How a transformed table is made from its input. Conditions come with the name they are reported by."""

    columns: Mapping[str, str] = field(default_factory=dict)  # column -> Spark SQL expression over the input
    where: tuple[tuple[str, str], ...] = ()
    keep_latest: tuple[str, ...] = ()
    where_latest: tuple[tuple[str, str], ...] = ()
    distinct: bool = False
    union: tuple[PartSpec, ...] = ()  # the sources, when there are several
    joins: tuple[JoinSpec, ...] = ()
    group_by: Mapping[str, str] = field(default_factory=dict)  # column -> expression, of a summed table
    totals: Mapping[str, str] = field(default_factory=dict)
    tolerance: Tolerance = Tolerance()  # for every number of a row
    history: HistorySpec | None = None  # the table keeps old versions; only the current ones are compared


RuleKind = Literal[
    "unique",
    "not_null",
    "allowed",
    "between",
    "refers_to",
    "conditions",
    "fresh",
    "one_current",
    "start",
    "order",
    "overlap",
    "gap",
    "flag",
    "unchanged",
]  # the second line: what holds for the versions of a history table


@dataclass(frozen=True)
class RuleSpec:
    """One rule that the rows of a table must keep."""

    kind: RuleKind
    name: str  # what it says, in words
    columns: tuple[str, ...] = ()
    severity: Status = Status.FAIL
    values: tuple[Any, ...] = ()  # those allowed, or the lowest and the highest
    sql: str = ""  # the condition, in the SQL of the table's engine
    other: Relation | None = None  # the table that has the values
    other_column: str | None = None
    age: timedelta | None = None  # how old the newest value may be


@dataclass(frozen=True)
class TableSpec:
    """Everything needed to check one table."""

    name: str
    source: SideSpec
    target: SideSpec
    keys: tuple[str, ...] = ()
    cutoff: CutoffSpec | None = None
    time_zone: str = "UTC"
    rename: Mapping[str, str] = field(default_factory=dict)
    ignore: frozenset[str] = frozenset()
    checks: tuple[CheckSpec, ...] = field(kw_only=True)
    stop_on_fail: bool = True
    recheck: bool = True
    recheck_wait: timedelta = timedelta(seconds=10)
    show_values: bool = False
    show_keys: bool = True
    expect: ExpectSpec | None = None  # for a transformed table: the source is its input
    rules: tuple[RuleSpec, ...] = ()

    @property
    def compared(self) -> bool:
        """Whether the table is compared with anything. A table can also have rules alone; its source is itself then."""
        return bool(self.checks)


DatabaseType = Literal["sqlserver", "postgres", "mysql"]
Driver = Literal["auto", "odbc", "jdbc", "psycopg", "pymysql", "pipeline", "copy"]


@dataclass(frozen=True)
class ConnectionSpec:
    """A database connection from the settings file. Secrets stay as references."""

    name: str
    server: str = ""
    database: str = ""
    port: int | None = None
    auth: Mapping[str, Any] | Literal["entra"] = "entra"
    driver: Driver = "auto"
    unity_connection: str | None = None
    encrypt: bool = True
    trust_server_certificate: bool = False
    read_only_replica: bool = False
    type: DatabaseType | None = "sqlserver"  # None: not looked up yet, or a database that only a pipeline can read
    fabric_connection: str | None = None  # the name or id as written; signing in turns it into the id
    ca_file: str | None = None
    # Signing in fills these in for a Fabric connection.
    fabric_type: str | None = None  # Fabric's own name for the type, such as "AzurePostgreSQL"
    note: str | None = None  # why it is read through a pipeline, in words for the user


@dataclass(frozen=True)
class Settings:
    """The project settings file."""

    connections: Mapping[str, ConnectionSpec]
    results_schema: str | None = None
    results_prefix: str = "dqparity_"
    save_results: bool = False
    defaults: Mapping[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class Window:
    """The cut-off as a SQL condition per side; None means no cut-off."""

    before_source: str | None = None
    before_target: str | None = None
    since_source: str | None = None
    label: str | None = None


@dataclass
class Measure:
    """One compared number or one schema problem."""

    metric: str
    status: Status
    column: str | None = None
    source_value: str | None = None
    target_value: str | None = None
    difference: str | None = None
    message: str | None = None


@dataclass
class CheckResult:
    """The outcome of one check on one table."""

    check: str
    status: Status
    message: str
    measures: list[Measure] = field(default_factory=list)
    tolerance: str | None = None
    source_sql: str | None = None
    target_sql: str | None = None
    seconds: float = 0.0


@dataclass
class Mismatch:
    """One row, or one value of a row, that differs."""

    kind: Literal["missing_in_target", "extra_in_target", "different", "duplicate_in_target", "breaks_rule"]
    keys: dict[str, str | None]
    column: str | None = None
    source_value: str | None = None
    target_value: str | None = None
    reason: str | None = None


@dataclass
class TableResult:
    """Everything found out about one table."""

    name: str
    source: str
    target: str
    status: Status
    checks: list[CheckResult]
    mismatches: list[Mismatch]
    not_compared: list[tuple[str, str]]
    cutoff: str | None = None
    target_version: int | None = None
    source_version: int | None = None
    started_at: datetime = field(kw_only=True)
    finished_at: datetime = field(kw_only=True)
    rechecked: bool = False
    stop_on_fail: bool = True
    source_filter: str | None = None
    target_filter: str | None = None
    ignored: tuple[str, ...] = ()  # columns that the check leaves out on purpose
    rows_skipped: str | None = None  # why the rows weren't compared one by one
    rows_columns: tuple[str, ...] = ()  # the rows check compares only these, when given
    metrics: tuple[str, ...] = tuple(METRICS)  # what this table was to be validated for
    compared: bool = True  # False for a table that only has rules
    transformed: bool = False  # compared with what a transformation should give, not with a copy
    rows_in: int | None = None  # rows of a transformation's input
    removed: tuple[tuple[str, int], ...] = ()  # what removed rows on purpose, and how many
    parts: tuple[tuple[str, int], ...] = ()  # the rows of the input from each of its sources, when there are several
    added: tuple[tuple[str, int], ...] = ()  # each join that found several rows for one, and how many that added
    unmatched: tuple[tuple[str, int], ...] = ()  # each joined table, and the kept rows it had no match for
    summed: bool = False  # its rows are totals of groups
    inputs: tuple[str, ...] = ()  # the tables it is made from
    step: int = 1  # 1 for a load; a transformed table comes after the tables it is made from
    broken_inputs: tuple[str, ...] = ()  # the first tables of this run, back from this one, that didn't pass


@dataclass(frozen=True)
class NotChecked:
    """A table of a table map that the run didn't check."""

    table: str
    side: Literal["source", "target"]
    reason: str
    expected: bool  # left out on purpose, or a Fabric table that no source table uses


def _json_safe(value: Any) -> Any:
    if isinstance(value, Enum):
        return value.value
    if isinstance(value, date | time):
        return value.isoformat()
    if isinstance(value, Decimal):
        return str(value)
    if is_dataclass(value):
        return {item.name: _json_safe(getattr(value, item.name)) for item in fields(value)}
    if isinstance(value, Mapping):
        return {key: _json_safe(item) for key, item in value.items()}
    if isinstance(value, list | tuple):
        return [_json_safe(item) for item in value]
    return value


@dataclass
class RunResult:
    """The outcome of one run over all its tables."""

    run_id: str
    started_at: datetime
    finished_at: datetime
    tables: list[TableResult]
    platform: str
    workspace: str | None
    notebook: str | None
    run_ref: str | None
    package_version: str
    saved_to: str | None = None
    not_checked: list[NotChecked] = field(default_factory=list)

    @property
    def status(self) -> Status:
        """The worst table's status. A source table that wasn't checked, though nobody left it out, is a warning."""
        forgotten = any(item.side == "source" and not item.expected for item in self.not_checked)
        tables = [table.status for table in self.tables]
        return Status.worst([*tables, Status.WARN] if forgotten else tables)

    @property
    def passed(self) -> bool:
        """Whether no table failed or errored."""
        return self.status in (Status.PASS, Status.WARN)

    def show(self) -> None:
        """Print the text summary."""
        from . import report

        report.safe_print(report.to_text(self))

    def save(self, path: str | Path) -> None:
        """Write the run as one HTML page. The path ends in .html or .htm; on Fabric it may start with Files/."""
        from . import page

        page.save(self, path)

    def to_dict(self) -> dict[str, Any]:
        """The whole result as JSON-safe data."""
        return {**_json_safe(self), "status": self.status.value, "passed": self.passed}

    def raise_if_failed(self) -> None:
        """Raise CheckFailed when any table failed or errored."""
        if self.passed:
            return
        names = [table.name for table in self.tables if table.status in (Status.FAIL, Status.ERROR)]
        raise CheckFailed(f"{len(names)} of {len(self.tables)} tables didn't pass: {', '.join(names)}.", self)

    def _repr_html_(self) -> str:
        from . import report

        return report.to_html(self)


class Side(Protocol):
    """A connected source or target."""

    dialect: Dialect
    label: str
    relation: Relation
    version: int | None

    def columns(self) -> list[Column]: ...

    def now(self) -> datetime:
        """The engine's clock, aware, with the server's own offset."""
        ...

    def rows(self, sql: str) -> list[tuple[Any, ...]]: ...

    def close(self) -> None: ...
