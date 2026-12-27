# dqparity design

dqparity checks that a table in a lakehouse matches the table it was loaded from, and keeps the evidence.
Version 0.3 reads SQL Server, Azure SQL, Fabric SQL database, Fabric warehouse, PostgreSQL, MySQL and MariaDB itself, and Oracle,
Snowflake and the other databases listed in section 10 by copying them through a Fabric connection. On the other side are Delta tables in Microsoft Fabric or Databricks, or a Fabric warehouse.
Either kind of side can be the source or the target.

The main way to name a source on Fabric is the connection that loads the data. Whoever checks a table shouldn't have to know whether its
server is public or behind a gateway: `fabric_connection: <name>` is enough, and section 10 finds a way to query through it.

This file is the contract between modules. If code and this file disagree, fix one of them in the same change.

## 1. Rules for all code

- Only `SELECT` runs against source and target. The package writes only its own results tables and, when a source is read through a
  pipeline, that pipeline, its files under `Files/dqparity/` and its temporary tables `dqparity_copy_...` in the notebook's own workspace.
- The only runtime dependency is PyYAML, which both platforms preinstall. Import `pyspark`, `pyodbc`, `mssql_python`, `psycopg`, `pymysql`,
  `notebookutils` and `databricks` lazily, inside functions. `import dqparity` must work without them.
- Python 3.11 to 3.13, Spark 3.5 to 4.x, ANSI mode on or off, any session time zone.
- Spark Connect must work (Databricks serverless): no RDD, `sparkContext`, `_jvm`, `_jdf`, `cache`, global temp views
  or fixed temp view names.
- Every query must be valid as a derived table, because Spark's JDBC reader wraps it as `SELECT * FROM (<query>) x`:
  no `ORDER BY`, no `WITH`, no `OPTION`, no semicolon, and every output column has an alias.
- Every query must give the same answer whatever the session's settings are. A pipeline runs each query on a connection that nobody can configure.
- Passwords and tokens never appear in config files, messages, logs, `repr` output or results.
- Plain, typed Python. Short docstrings that say what a function is for. Comments only where the reason isn't obvious.
  No unused options, no speculative abstractions.
- User-facing messages are plain sentences that say what is wrong and what to do about it.

## 2. Files

| File | Holds |
|---|---|
| `errors.py` | `DQParityError`, and its subclasses `ConfigError`, `ConnectionFailed` (with its own subclasses `LoginFailed` and `Unreachable`), `CheckFailed`; turns any error into one safe line |
| `model.py` | the shared types in section 3 |
| `config.py` | reads YAML or dicts into `TableSpec`, `ConnectionSpec`, `Settings` |
| `compare.py` | pairs columns, chooses how each pair is compared, decodes comparison text for display |
| `dialects/base.py`, `tsql.py`, `spark.py`, `postgres.py`, `mysql.py` | build all SQL |
| `platforms.py` | which platform this is, the Spark session, secrets, file paths |
| `connections/__init__.py` | `sign_in`, `open_client`, `open_side`: which way a connection is read |
| `connections/auth.py` | Entra tokens, logins, and what a Fabric connection holds |
| `connections/base.py` | what all database connections share: `SqlClient`, `DatabaseSide`, known failures, retrying, `UnityClient` |
| `connections/sqlserver.py`, `postgres.py`, `mysql.py` | the clients of each database, and its side |
| `connections/fabric.py` | the few calls of Fabric's REST API |
| `connections/pipeline.py` | queries that a Fabric pipeline runs through a connection |
| `connections/copied.py` | a source that a pipeline copies into the lakehouse first |
| `connections/spark_table.py` | `SparkSide` |
| `checks.py` | schema, row count and totals |
| `duplicates.py` | repeated keys and rows |
| `transform.py` | what a transformed table should hold, as a query over its input |
| `rulebook.py` | rules on the data of one table |
| `history.py` | the periods of a history table (SCD type 2) |
| `rows.py` | exact row matching |
| `runner.py` | `run(...)`: cut-off, threads, re-check, stop |
| `report.py` | text and HTML summaries |
| `store.py` | results tables |
| `drafting.py` | `draft(...)` and `draft_from_pipeline(...)`: write check files |

## 3. Shared types (`model.py`)

```python
class Status(str, Enum):            # order: pass < warn < error < fail
    PASS = "pass"; WARN = "warn"; ERROR = "error"; FAIL = "fail"
    @classmethod
    def worst(cls, statuses: Iterable["Status"]) -> "Status": ...    # PASS when empty

class Family(str, Enum):
    NUMBER = "number"; FLOAT = "float"; BOOLEAN = "boolean"; DATE = "date"; TIMESTAMP = "timestamp"
    TIME = "time"; TEXT = "text"; GUID = "guid"; BINARY = "binary"; OTHER = "other"

@dataclass(frozen=True)
class ColumnType:
    family: Family
    native: str                     # the engine's own name, such as "decimal(18,2)"
    scale: int = 0                  # NUMBER: decimals. TIMESTAMP, TIME: fraction digits
    whole_max: int | None = None    # NUMBER: largest whole part it can hold
    length: int | None = None       # TEXT: characters. BINARY: bytes. None means no limit, or unknown
    fixed: bool = False             # CHAR and NCHAR, which pad with spaces
    instant: bool = False           # TIMESTAMP that is a point in time (datetimeoffset, timestamptz, Spark TIMESTAMP).
                                    # False is a clock reading without a zone (datetime2, TIMESTAMP_NTZ)
    utc_only: bool = False          # an instant that its engine can't read in a named time zone (datetimeoffset, MySQL's TIMESTAMP)
    six_digits: bool = False      # MySQL's FLOAT: its server never gives out more significant digits
    widened: bool = False         # holds more than the source's values need: a copy's type, or a Spark string

@dataclass(frozen=True)
class Column:
    name: str
    type: ColumnType
    nullable: bool = True

@dataclass(frozen=True)
class Relation:                     # exactly one of table and query is set
    table: tuple[str, ...] | None = None
    query: str | None = None
    filter: str | None = None       # extra condition in the engine's own SQL
    version: int | None = None      # Delta version to read

@dataclass(frozen=True)
class How:                          # how both sides of a pair become comparable
    family: Family
    scale: int = 0                  # NUMBER only
    trim: bool = False              # TEXT only: ignore trailing spaces
    time_zone: str | None = None    # TIMESTAMP only: IANA zone to read instants in. None means UTC
    needs_offset: bool = False      # TIMESTAMP only: text without an offset can't be compared, because its zone isn't UTC
    six_digits: bool = False      # FLOAT only: compared to 6 significant digits

class Field(NamedTuple):            # one side of a pair, as the dialects see it
    column: Column
    how: How

@dataclass(frozen=True)
class Pair:
    name: str                       # the source column's name, used in results
    source: Column
    target: Column
    how: How
    # properties: source_field -> Field, target_field -> Field

@dataclass(frozen=True)
class Pairing:
    pairs: tuple[Pair, ...]
    missing: tuple[Column, ...]                  # in the source, not in the target
    extra: tuple[Column, ...]                    # in the target, not in the source
    not_compared: tuple[tuple[str, str], ...]    # (column, reason)
    # method: find(name) -> Pair | None, by source or target name, ignoring case

MetricKind = Literal["rows", "sum", "min", "max", "nulls", "length"]

@dataclass(frozen=True)
class Metric:
    kind: MetricKind
    field: Field | None = None      # None only for "rows"

@dataclass(frozen=True)
class Tolerance:
    absolute: Decimal = Decimal(0)
    percent: Decimal = Decimal(0)   # of the source value
    # allows(source, target) -> bool: |source - target| <= max(absolute, percent of |source|)
    # str() -> "0", "0.01" or "0.5%"

@dataclass(frozen=True)
class SideSpec:
    relation: Relation
    connection: str | None = None   # None means the current Spark session

@dataclass(frozen=True)
class CutoffSpec:
    source_column: str
    target_column: str
    lag: timedelta | None = None    # exactly one of lag and at is set
    at: datetime | date | Decimal | None = None

@dataclass(frozen=True)
class CheckSpec:
    kind: Literal["schema", "row_count", "duplicates", "totals", "rows"]
    severity: Status = Status.FAIL                       # status when the check doesn't hold: FAIL or WARN
    tolerance: Tolerance = Tolerance()
    columns: tuple[str, ...] | None = None               # totals, rows: None means every comparable column. duplicates: the keys
    sample: int = 100                                    # rows: how many differing rows to list
    max_rows: int = 200_000                              # rows: most row hashes to read per side
    types: Literal["fail", "warn", "ignore"] | None = None            # schema: None means section 7's default
    extra_columns: Literal["fail", "warn", "ignore"] = "ignore"       # schema

@dataclass(frozen=True)
class TableSpec:
    name: str
    source: SideSpec
    target: SideSpec
    keys: tuple[str, ...] = ()
    cutoff: CutoffSpec | None = None
    time_zone: str = "UTC"
    rename: Mapping[str, str]       # source name -> target name; default empty
    ignore: frozenset[str]          # default empty
    checks: tuple[CheckSpec, ...]
    stop_on_fail: bool = True
    recheck: bool = True
    recheck_wait: timedelta = timedelta(seconds=10)
    show_values: bool = False
    show_keys: bool = True

@dataclass(frozen=True)
class ConnectionSpec:
    name: str
    server: str = ""
    database: str = ""
    port: int | None = None
    auth: Mapping[str, Any] | Literal["entra"] = "entra"      # secrets stay as references, never values
    driver: Literal["auto", "odbc", "jdbc", "psycopg", "pymysql", "pipeline", "copy"] = "auto"
    unity_connection: str | None = None
    encrypt: bool = True
    trust_server_certificate: bool = False
    read_only_replica: bool = False
    type: Literal["sqlserver", "postgres", "mysql"] | None = "sqlserver"   # None: not looked up yet, or a database without a dialect
    fabric_connection: str | None = None                      # the name or ID as written; sign_in turns it into the ID
    ca_file: str | None = None
    fabric_type: str | None = None                            # filled in by sign_in: Fabric's own name for the type, such as "AzurePostgreSQL"
    note: str | None = None                                   # filled in by sign_in: why it is read through a pipeline, in words for the user

@dataclass(frozen=True)
class Settings:
    connections: Mapping[str, ConnectionSpec]
    results_schema: str | None = None
    results_prefix: str = "dqparity_"
    save_results: bool = False      # True when the settings file has a results section
    defaults: Mapping[str, Any]

@dataclass(frozen=True)
class Window:                       # the cut-off as a SQL condition per side; None means no cut-off
    before_source: str | None = None
    before_target: str | None = None
    since_source: str | None = None
    label: str | None = None        # such as "updated_at before 2026-12-24 17:45:00"

@dataclass
class Measure:
    metric: str                     # rows, sum, min, max, nulls, length, column, type
    status: Status
    column: str | None = None
    source_value: str | None = None
    target_value: str | None = None
    difference: str | None = None
    message: str | None = None

@dataclass
class CheckResult:
    check: str
    status: Status
    message: str
    measures: list[Measure]         # default empty
    tolerance: str | None = None
    source_sql: str | None = None
    target_sql: str | None = None
    seconds: float = 0.0

@dataclass
class Mismatch:
    kind: Literal["missing_in_target", "extra_in_target", "different", "duplicate_in_target"]
    keys: dict[str, str | None]     # or {"key_hash": "..."} when keys are hidden or there are none
    column: str | None = None       # set when kind is "different"
    source_value: str | None = None
    target_value: str | None = None
    reason: str | None = None

@dataclass
class TableResult:
    name: str
    source: str                     # label, such as "erp: sales.orders"
    target: str
    status: Status
    checks: list[CheckResult]
    mismatches: list[Mismatch]
    not_compared: list[tuple[str, str]]
    cutoff: str | None = None
    target_version: int | None = None
    source_version: int | None = None
    started_at: datetime
    finished_at: datetime
    rechecked: bool = False
    stop_on_fail: bool = True

@dataclass
class RunResult:
    run_id: str                     # uuid4
    started_at: datetime            # aware, UTC
    finished_at: datetime
    tables: list[TableResult]
    platform: str
    workspace: str | None
    notebook: str | None
    run_ref: str | None
    package_version: str
    saved_to: str | None = None
    # properties: status, passed (bool: no table failed or errored)
    # methods: show(), to_dict(), raise_if_failed(), _repr_html_() (the first and last use report.py)

class Side(Protocol):
    dialect: "Dialect"
    label: str
    relation: Relation              # pinned to a version when possible
    version: int | None
    def columns(self) -> list[Column]: ...
    def now(self) -> datetime: ...               # the engine's clock, aware, with the server's own offset
    def rows(self, sql: str) -> list[tuple[Any, ...]]: ...
    def close(self) -> None: ...
```

### Errors (`errors.py`)

```python
def engine_message(error: BaseException) -> str   # what the database or Spark said, on one line, without stack traces or driver noise
def mask_values(text: str) -> str                 # takes out quoted text and numbers when the message is about a value
def describe(error: BaseException) -> str         # for results and logs: a DQParityError's own text, otherwise "Type: masked engine message"
def pipeline_message(text: str) -> str            # the database's own words inside a failed Copy's message
```

Engines quote row values in some errors ("Conversion failed when converting the nvarchar value 'abc' to data type int"). `mask_values`
turns that into "... the nvarchar value '...' ...", from the first quote to the last, because a value can contain quotes. Messages that are
about names ("Invalid column name 'x'", "Login failed for user 'x'", syntax errors) stay whole, because the name is what the user needs.
Every message from an engine goes through `mask_values` before it is shown, logged or stored, whatever `show_values` says.

## 4. Config files

A project is a folder with one settings file, `dqparity.yml`, and any number of check files.

```yaml
# dqparity.yml
connections:
  shop:                                      # the Fabric connection that loads the data, by name or ID
    fabric_connection: Shop MySQL            # gives the type, server, database and sign-in
  erp:                                       # or a server, as in version 0.1
    server: erp-sql.database.windows.net     # host, host\instance or host,port
    database: erp
    auth: entra                              # the default for SQL Server. Other forms are below
  crm:
    type: postgres                           # sqlserver (default), postgres or mysql (also for MariaDB)
    server: crm.example.com
    database: crm
    auth: {user: reader, password: {key_vault: "https://x.vault.azure.net/", secret: crm-reader}}
results:                                     # leave out to not save results
  schema: dq                                 # default: the session's current schema
  prefix: dqparity_                        # default
defaults:                                    # merged under every check file; the check file wins
  source: {connection: erp}
  cutoff: {lag: 15m}
```

```yaml
# checks/orders.yml
name: orders                                 # default: the file name without extension
source: {connection: erp, table: sales.orders, filter: "region_id = 4"}     # or query: instead of table:
target: {table: sales.orders}                # add connection: for a warehouse
keys: [order_id]                             # one name for both sides, or the source's name when renamed
cutoff:
  column: updated_at                         # or {source: ModifiedDate, target: modified_date}
  lag: 15m                                   # s, m, h or d. Or at: 2026-12-01T00:00:00, or a number for number columns
time_zone: UTC                               # zone that date-times without an offset are in, when the target stores instants
columns:
  rename: {cust_no: customer_id}             # source: target
  ignore: [etl_loaded_at]                    # skipped on both sides
checks:                                      # default: schema, row_count, duplicates, totals and rows, with or without keys
  - schema
  - row_count: {tolerance: 0.5%}             # a number or a percentage
  - totals: {columns: [amount], tolerance: 0.01, severity: warn}
  - rows: {sample: 50}
on_fail: stop                                # or continue
recheck: true                                # or false, or a wait such as 30s
show_values: false                           # true stores real values of differing rows
show_keys: true
```

**Connections.** A connection is one of three kinds:

| Kind | Needs | May also have |
|---|---|---|
| `fabric_connection` (Fabric only) | the connection's name or ID | `database` (when the connection doesn't name one), `driver`, `encrypt`, `trust_server_certificate`, `ca_file`, `read_only_replica` |
| `server` | `server`, `database`; `auth` for postgres and mysql | `type`, `port`, `driver`, `encrypt`, `trust_server_certificate`, `ca_file` (postgres, mysql), `read_only_replica` (sqlserver) |
| `unity_connection` (Databricks only) | the connection's name, `database` | `type` |

- A setting that belongs to another kind or type is a problem that says so: "server isn't used with fabric_connection, which holds it. Remove it."
- `type`: `sqlserver` (default), `postgres` (also `postgresql`), `mysql` (also `mariadb`). Anything else is a problem that lists these and says that any other
  database can be read with `fabric_connection`. With `fabric_connection` the spec's `type` is None until `sign_in` has looked it up.
- `driver`: `auto` (default); `odbc` or `jdbc` for sqlserver, `psycopg` for postgres, `pymysql` for mysql; `pipeline` or `copy` only with `fabric_connection`, where all of them
  are accepted because the type isn't known yet.
- `port`: also accepted inside `server`, as `host,port` for sqlserver and `host:port` for the others.
- `ca_file`: a file with the certificates of the authority that signed the server's certificate, for servers whose authority isn't publicly known (Amazon RDS, Google Cloud SQL, own servers). Together with `trust_server_certificate: true` the authority is still checked and only the server's name isn't, for certificates that don't hold the address (Google Cloud SQL, MySQL's own).

`auth` for sqlserver is `entra` (default) or one of:

```yaml
auth: {user: reader, password: <secret>}
auth: {tenant_id: "...", client_id: "...", client_secret: <secret>}
auth: {access_token: <secret>}
auth: {fabric_connection: "<connection ID>"}     # only the sign-in comes from the connection
```

where `<secret>` is one of `{key_vault: "https://x.vault.azure.net/", secret: name}`, `{scope: name, key: name}`
or `{env: NAME}`. A plain string there is a `ConfigError` that explains why. postgres and mysql take the first and the last form only; a missing or other `auth` there is a problem.

`config.py` provides:

```python
def load_settings(source: str | Path | Mapping | None, variables: Mapping[str, str] | None = None) -> Settings
def load_checks(checks: str | Path | Mapping | Sequence, settings: Settings,
                variables: Mapping[str, str] | None = None) -> list[TableSpec]
def find_settings(checks) -> Path | None      # dqparity.yml or .yaml next to the checks, or one folder up
def split_name(text: str) -> tuple[str, ...]  # "[my schema].[a.b]", `a`.`b` and "a"."b" keep dots inside quotes
def parse_tolerance(value) -> Tolerance
def parse_duration(value) -> timedelta
```

- A folder means every `.yml` and `.yaml` file under it except the settings file, in name order. A file can hold several
  documents separated by `---`. Table names must be unique in a run.
- `${name}` in any string is replaced from `variables`. An unknown name is an error. `$${` is a literal `${`.
- Unknown settings are errors with a suggestion: `orders.yml: checks[1].totals.tolerence isn't a setting. Did you mean tolerance?`
- Collect every problem in all files and raise one `ConfigError` that lists them.
- A `filter` or `query` with a semicolon outside quotes and comments is an error: only one statement is allowed. What counts as quoted depends on the side's database (Spark without a connection):
  PostgreSQL has `'...'`, `E'...\'...'`, `"..."`, `$tag$...$tag$` and nested `/* */`; MySQL has backslashes in `'...'` and `"..."`, backticks, and `#` comments. For a Fabric connection the type isn't known yet, so there it is only
  a problem when every database's rules find one.

More rules for connections and semicolons, as built:

- With `unity_connection`, the settings `driver`, `encrypt`, `trust_server_certificate` and `read_only_replica` change nothing. They are accepted so that version 0.1 files still load.
- `server` holds no `;`, `=`, `@` or `://`: a connection string or URL there is a problem.
- Block comments nest in T-SQL, Spark and PostgreSQL, not in MySQL. In MySQL `--` starts a comment only before a space or the end of the text, and `/*! ... */` and `/*M! ... */` are read as SQL. A quote or comment that is never closed hides nothing.

## 5. Pairing and comparing columns (`compare.py`)

```python
def pair_columns(source: Sequence[Column], target: Sequence[Column], rename: Mapping[str, str] = {},
                 ignore: Collection[str] = (), time_zone: str = "UTC") -> Pairing
def choose(source: ColumnType, target: ColumnType, time_zone: str = "UTC") -> How | str     # a string is the reason it can't
def decode(text: str | None, how: How) -> Any            # comparison text -> Decimal, float, bool, date, datetime, time, str, bytes
def display(value: Any, how: How) -> str | None          # for results: ISO dates, plain decimals; works on decoded and on metric values
def normalise(value: Any, metric: Metric) -> Any         # a driver's raw metric value -> int, Decimal, float or None
```

Names match in this order: `rename`; exact; ignoring case; ignoring case with each of ``space , ; { } ( ) \n \t =`` in the
source name replaced by `_`, because Delta doesn't allow those characters. `ignore` applies to either side's name, ignoring case.

| Source and target families | Compared as |
|---|---|
| NUMBER, NUMBER | NUMBER with the larger scale |
| NUMBER, BOOLEAN | NUMBER with the number's scale |
| NUMBER with FLOAT or TEXT | NUMBER with scale max(number's scale, 6), so extra digits on the other side still show |
| same family: BOOLEAN, FLOAT, DATE, GUID, BINARY, TIME | that family |
| DATE with TIMESTAMP or TEXT | TIMESTAMP, so a time of day on the other side still shows |
| TIME with TIMESTAMP or TEXT | TIME |
| TEXT, TEXT | TEXT, with `trim` when either side is CHAR or NCHAR |
| GUID, TEXT | GUID |
| TIMESTAMP, TIMESTAMP | TIMESTAMP |
| TEXT with FLOAT, BOOLEAN or TIMESTAMP | the other family; the text side is converted with TRY_CAST |
| anything else, or OTHER on either side | not compared, with a reason such as "geography can't be compared" |

- A NUMBER scale is lowered to `38 - digits(whole_max)` when the whole part needs the room (the larger `whole_max` of the two).
- When a conversion fails, the comparison text is `?` plus the original text (section 6), and `decode` returns that original text as a `str`.
- A text that ends in an offset ("2024-05-06 07:08:09.1234571 -08:00", "...Z") is an instant; without one it is a clock reading. Spark 3.5
  loads `datetimeoffset` as such text, so this is common. Both sides of a TIMESTAMP pair become a clock reading in `time_zone`.
- Text counts as a date-time only as `yyyy-mm-dd`, then optionally a space or `T` and `hh:mm[:ss[.1 to 7 digits]]`, then, only after seconds,
  optionally `Z`, `+hh:mm` or `+hhmm` up to 14:00, with spaces around it allowed. Text counts as a time as `hh:mm[:ss[.1 to 7 digits]]`. Everything else, and years
  outside 1 to 9999, gives `?` on both engines. Each engine accepts more forms than these, but not the same ones, and some silently (Spark drops the
  zone in "... America/New_York", T-SQL rounds an 8th decimal).
- `time_zone` is set on `How` when the zone isn't UTC, at most one side is an instant, and at least one side is an instant or TEXT.
  An instant whose engine can't read named zones (`utc_only`) is an exception. With TEXT the pair is compared in UTC and `needs_offset` is set on `How`: text without
  an offset then gives `?`, because reading it as UTC could make different moments look equal. With a clock reading or DATE it isn't
  compared: "a time_zone other than UTC needs the date-time without an offset to be in the SQL database".
- Known limit: with `time_zone` set, two moments an hour apart look the same when both fall in the hour that repeats as clocks go back.

MySQL and MariaDB give every client their FLOAT columns with 6 significant digits only (16777216 arrives as 16777200), so no load can hold more. When either side's type has `six_digits`, FLOAT values
are compared as `How(FLOAT, six_digits=True)`: the double nearest to the value rounded to 6 significant digits. Spark `CAST(format_string('%.5e', v) AS DOUBLE)` (behind `v IS NOT NULL`), T-SQL `CAST(CONVERT(varchar(30), v, 0) AS float)`,
PostgreSQL `to_char(v, '9.99999EEEE')::float8` (NaN and infinity unchanged), MySQL `CAST(c AS CHAR) + 0e0` for a FLOAT column, wherever its value is used.

A `DOUBLE(M,D)` is given out with D decimals only, while the server may store -3.0056000000000003 for -3.00560. So it is read the same way, but compared as a double.

## 6. SQL (`dialects/`)

All dialects turn a value into the same **comparison text**, so its SHA-256 hash is identical on every engine. All
expressions here were run on the real engines and gave equal results. Don't rewrite them for style.

```python
class Dialect(ABC):
    name: str
    encodings: tuple[Encoding, ...]                      # those the engine can hash text in
    encoding: Encoding                                   # the one this dialect uses
    def using(self, encoding: Encoding) -> Self          # the same dialect with another encoding
    def quote(self, name: str) -> str
    def parse_type(self, native: str) -> ColumnType
    def typed(self, field: Field) -> str                 # value in a native type, for sums, minimums and maximums
    def text(self, field: Field) -> str                  # comparison text; NULL stays NULL
    def before(self, column: Column, value) -> str       # "(c < value OR c IS NULL)", so rows without a date are still checked
    def since(self, column: Column, value) -> str        # "c >= value"
    def totals_query(self, relation, metrics: Sequence[Metric], where: str | None = None) -> str
        # one row, one column per metric, in order
    def buckets_query(self, relation, keys: Sequence[Field], fields: Sequence[Field], buckets: int, where=None) -> str
        # (bucket, rows, checksum)
    def hashes_query(self, relation, keys, fields, buckets: int, chosen: Sequence[int], in_window: str | None = None) -> str
        # (key_hash, row_hash, in_window 1 or 0), for rows in the chosen buckets, whether or not they are before the cut-off
    def values_query(self, relation, keys, fields, key_hashes: Sequence[str]) -> str
        # (key_hash, comparison text of each field in order)

def shared_encoding(source: Dialect, target: Dialect) -> Encoding
```

`where` is added to `relation.filter` with AND, each in brackets, with a line break before the closing bracket of a filter or query, because it may end in a `--` comment. An empty `keys` means the whole row is the key.
`value` for `before` and `since` is a naive datetime (clock reading), an aware UTC datetime (instant), a date or a Decimal,
already cut to whole seconds. Hashes are hex; callers lower-case them.

**Failed conversions:** TRY_CAST gives NULL when text isn't a number or date, or a float is too large for a decimal. Left alone, that would
equal a real NULL on the other side and hide the difference. So wherever `typed` uses TRY_CAST, `text` is
`CASE WHEN c IS NOT NULL AND typed IS NULL THEN '?' + <the column's own text> ELSE <normal text> END`. The column's own text is `c` for TEXT
(count its length in the T-SQL bound) and the exact-bits text for FLOAT.

**Row text:** each column's text, or U+FFFE for NULL, joined with U+FFFF. Unicode reserves both code points for internal use, so real text
can't imitate a NULL or a column boundary. **Row hash:** SHA-256 of that text in the shared encoding. **Bucket:** the first 2 bytes of the key hash, as a number, modulo the bucket count. **Checksum:** the sum of
bytes 1 to 7 of the row hash, as numbers. A sum doesn't depend on row order, and a duplicate changes it. The chance that a difference leaves it
unchanged is 1 in 2^56, about 1 in 10^17.

**Shared encoding:** both sides must hash the same bytes. `shared_encoding` gives UTF-16LE when T-SQL is one of the sides and the other one knows it,
because T-SQL stores text that way, and UTF-8 otherwise. The runner calls `using(...)` on both dialects. PostgreSQL knows only UTF-8, so opposite it
T-SQL hashes UTF-8, which takes SQL Server 2019 or later, Azure SQL or a warehouse. The `length` metric counts in the shared encoding too (UTF-16 units or
UTF-8 bytes): engines disagree on what a character is, but not on this.

**Exact numbers:** `sum`, `min` and `max` of NUMBER are returned as text by every dialect except Spark (`_exact`), because a Fabric pipeline fails on a number with
more than 28 digits. `normalise` reads text and numbers alike.

### T-SQL

| Family | `typed` | `text` |
|---|---|---|
| NUMBER | `CAST(c AS decimal(38,s))`; from TEXT `TRY_CAST`; from FLOAT, below | `CONVERT(nvarchar(50), typed)`; whole-number types at scale 0: `CONVERT(nvarchar(20), c)` |
| BOOLEAN | `CAST(c AS int)`; from TEXT the words Spark reads: 1, t, true, y, yes and 0, f, false, n, no | `CONVERT(nvarchar(1), typed)` |
| DATE | `DATEDIFF(day, CAST('1970-01-01' AS date), c)` | `CONVERT(nvarchar(12), typed)` |
| TIMESTAMP | `DATEDIFF_BIG(microsecond, CAST('1970-01-01' AS datetime2(7)), CAST(x AS datetime2(7)))` | `CONVERT(nvarchar(20), typed)` |
| TIME | `DATEDIFF_BIG(microsecond, CAST('00:00:00' AS time(7)), CAST(c AS time(7)))`; from TEXT `TRY_CAST` of text like `hh:mm%` | `CONVERT(nvarchar(20), typed)` |
| TEXT | `CAST(c AS nvarchar(n))`, or `nvarchar(max)` when longer than 4000 or unknown; `RTRIM(...)` with `trim` | same |
| GUID | `LOWER(CONVERT(nvarchar(36), c))`; from TEXT `LOWER(RTRIM(CAST(c AS nvarchar(n))))` | same |
| BINARY | `c`; `CONVERT(binary(8), c)` for rowversion; `CAST(c AS varbinary(max))` for image | `CONVERT(nvarchar(2n), typed, 2)`, or `nvarchar(max)` |
| FLOAT | `CAST(c AS float)`; from TEXT `TRY_CAST` | exact bits, below |

For TIMESTAMP, `x` is `CAST(c AS datetime2(3))` for `datetime` (its real precision; a direct cast to datetime2(7) gives
.0033333), `SWITCHOFFSET(c, '+00:00')` for `datetimeoffset`, and `c` otherwise. For TEXT, only text starting `yyyy-` is converted, because
`TRY_CAST` also takes bare times and local forms: with an offset at its end `SWITCHOFFSET(TRY_CAST(... AS datetimeoffset(7)), '+00:00')`, or NULL when
`time_zone` is set; without one `TRY_CAST(... AS datetime2(7))`, or NULL when `needs_offset` is set. `TRY_CAST` doesn't read `+0530`, or `T` without seconds, so
the text is rebuilt first. Write offset patterns as `[-+]`: in a binary collation `[+-]` is a range that matches digits.

`TRY_CAST` reads empty text as 0 or 1900-01-01, so empty text becomes NULL first and ends up as `?`.

A FLOAT compared as NUMBER is the shortest decimal that reads back as the same float, which is what Spark's cast gives. T-SQL converts
the exact binary value instead (123456789012.34 becomes ...339996), so it is rounded to 15 significant digits, or to 16 or 17 when fewer
don't read back as the same float. Rounding everything to 15 would report correct 16-digit ids as different. With `x = CAST(c AS float)`,
`w = TRY_CAST(x AS decimal(38, max(s, 22)))`, `m = CONVERT(int, ISNULL(FLOOR(LOG10(NULLIF(ABS(x), 0))), 0))` and `r(k) = ROUND(w, k - m)`:

```sql
CASE WHEN ABS(x) < 1E15
     THEN CAST(CASE WHEN f(r(14)) = x THEN r(14) WHEN f(r(15)) = x THEN r(15) ELSE r(16) END AS decimal(38,s))
     ELSE ROUND(TRY_CAST(x AS decimal(38,s)), 16 - m) END
```

`f(d)` is the float nearest to a decimal. Below compatibility level 130, `CAST(d AS float)` misses it for 1 to 6% of ordinary decimals, while going
through text (`CAST(CONVERT(varchar(50), d) AS float)`) is right at every level but takes 70% longer. So `f` tests a constant that the
inexact cast gets wrong, which the server does once per query, and goes through text only there. What is left below level 130, because `TRY_CAST(x AS decimal)`
itself is less exact there: about 0.5% of floats that use 16 or 17 digits differ in the last one, and decimals after the 17th are lost.

On 30,030 values at six scales this equals the shortest decimal on Azure SQL and on a warehouse, except for 8 values that lie exactly halfway
between two 16-digit decimals. Before JDK 19, Java itself doesn't always find the shortest one, so floats above 1e12 that use all 17 digits can
differ in the last digit. That shows as a difference; it never hides one. Ids up to 2^53 and money up to 16 digits agree.

FLOAT text, with `B = CAST(4503599627370496 AS bigint)` (without the cast T-SQL treats the number as a decimal and the
division isn't whole) and `b = CONVERT(bigint, CONVERT(binary(8), ABS(CAST(c AS float))))`:

```sql
CASE WHEN c IS NULL THEN NULL WHEN ABS(CAST(c AS float)) < 2.2250738585072014E-308 THEN N'0'
     ELSE CONCAT(b / B - 1023, N':', CASE WHEN c < 0 THEN N'-' ELSE N'' END, b % B + B) END
```

It reads as `exponent:m`, where m is a signed 53-bit whole number and the value is m * 2^(exponent - 52). The sign belongs
to m. In front of the exponent it would be ambiguous: -8.0 and 0.125 would both read `-3:4503599627370496`.

- NULL marker: `ISNULL(text, NCHAR(65534))`. Separator: `NCHAR(65535)`. `CONCAT` takes at most 254 arguments, so nest it for wide tables.
- `nvarchar(4000)` hashes 3 times faster than `nvarchar(max)`, but `CONCAT` cuts text at 4000 characters unless an argument
  is `max`. Add up the longest text each column can produce (50, 20, 12, 36, 40 for FLOAT, n, 2n) plus separators. Only when
  the total is at most 4000 leave `max` out. Otherwise cast the first argument of every `CONCAT` to `nvarchar(max)`.
- `HASHBYTES('SHA2_256', row_text)`; hex is `CONVERT(varchar(64), h, 2)`. In UTF-8 the row text is
  `CAST(row_text COLLATE Latin1_General_100_BIN2_UTF8 AS varchar(max))`, or `varchar(8000)` when three bytes for each character fit in that.
  Half a surrogate pair becomes U+FFFD in UTF-8, which would hide a difference. So there the text of an `nchar`, `nvarchar`, `ntext` or `sysname` column that holds one gets
  U+FFFE in front; such a column counts one character more in both bounds.
- Bucket: `CONVERT(int, SUBSTRING(kh, 1, 2)) % n`. Checksum: `SUM(CONVERT(decimal(38,0), CONVERT(bigint, SUBSTRING(rh, 1, 7))))`.
- T-SQL calculates an expression again wherever its name is used, so a hash named in a subquery is calculated once for the bucket, once for the
  checksum and once for every entry of an `IN` list. The maximum of a single value stops that. Give each hash its own
  `CROSS APPLY (SELECT MAX(v) AS dqparity_hash FROM (VALUES (HASHBYTES(...))) AS t(v)) AS dqparity0`: then a filter on the key hash runs before the row
  hash is calculated. The table's own columns are in scope there, so a short name such as `h` would be ambiguous in a table that has one.
- Filter chosen buckets with a lookup, one byte for each bucket: `SUBSTRING(0x000100..., bucket + 1, 1) = 0x01`. Filter key hashes with a join:
  `kh IN (SELECT v FROM (VALUES (0xABCD...), ...) AS w(v))`.
- Measured on 3 million rows of 14 columns, reading 198 of 3,000 buckets: a plain `IN` list over 200 seconds, a join 8 to 14 (T-SQL runs it on one
  core), the lookup 1.8. With 4,000 of 65,536 buckets the lookup takes 2.0. It gives the same rows on a warehouse and a lakehouse endpoint.
- `rows` is `COUNT_BIG(*)`; `nulls` is `COUNT_BIG(*) - COUNT_BIG(c)`, on the column itself, so text that can't be converted isn't counted as NULL (`COUNT_BIG(CASE WHEN c IS NOT NULL THEN 1 END)` for `text`, `ntext`, `image` and `xml`); `sum` of BOOLEAN is `SUM(CAST(typed AS bigint))`;
  `length` is `SUM(CAST(DATALENGTH(typed) / 2 AS bigint))` for TEXT and without `/ 2` for BINARY, and in UTF-8 `DATALENGTH(CAST(typed COLLATE Latin1_General_100_BIN2_UTF8 AS varchar(max)))` for TEXT.
- Literals: naive datetime `CAST('2026-12-24T17:45:00' AS datetime2(0))`, instant `CAST('2026-12-24T17:45:00+00:00' AS datetimeoffset(0))`,
  `CAST('2026-12-24' AS date)`, plain numbers. Text is `N'...'` with quotes doubled. Names are `[...]` with `]` doubled.
- Types: `timestamp` and `rowversion` are BINARY(8), not date-times. `money` is NUMBER scale 4 up to 922337203685477, `smallmoney`
  scale 4 up to 214748. `tinyint` goes up to 255. `text`, `ntext`, `xml` and `sysname` are TEXT. `sql_variant`, `hierarchyid`,
  `geography`, `geometry`, `json` and `vector` are OTHER, and so is any type not listed.

### Spark SQL

| Family | `typed` | `text` |
|---|---|---|
| NUMBER | `CAST(c AS DECIMAL(38,s))`; from TEXT `try_cast`; from FLOAT `try_cast(CAST(c AS DOUBLE) AS DECIMAL(38,s))`; from BOOLEAN through INT | `CAST(typed AS STRING)` up to scale 6, above that `replace(format_number(typed, s), ',', '')`, because Spark writes small decimals as 1E-10; whole-number types at scale 0: `CAST(c AS STRING)` |
| BOOLEAN | `CAST(c AS INT)`; from TEXT `CAST(try_cast(c AS BOOLEAN) AS INT)` | `CAST(typed AS STRING)` |
| DATE | `datediff(c, DATE'1970-01-01')` | `CAST(typed AS STRING)` |
| TIMESTAMP | `unix_micros(c)`; with a zone `unix_micros(from_utc_timestamp(c, 'zone'))`; TIMESTAMP_NTZ, below; from DATE `CAST(datediff(c, DATE'1970-01-01') AS BIGINT) * 86400000000L`; from TEXT, below | `CAST(typed AS STRING)` |
| TIME | from TIMESTAMP `pmod(unix_micros(c), 86400000000L)`; from TIME the NTZ form without the day part; from TEXT the same on `try_cast(concat('1970-01-01 ', c) AS TIMESTAMP_NTZ)` | `CAST(typed AS STRING)` |
| TEXT | `c`; `rtrim(c)` with `trim` | same |
| GUID | `lower(rtrim(c))` | same |
| BINARY | `c` | `hex(c)` |
| FLOAT | `CAST(c AS DOUBLE)`; from TEXT `try_cast` | exact bits, below |

TIMESTAMP_NTZ (the `L` suffixes matter: minutes times 60000000 overflows an INT):

```sql
(datediff(to_date(c), DATE'1970-01-01') * 86400000000L + hour(c) * 3600000000L + minute(c) * 60000000L
 + CAST(extract(SECOND FROM c) * 1000000 AS BIGINT))
```

TIMESTAMP from TEXT: with an offset at the end `unix_micros(try_cast(c AS TIMESTAMP))`, through `from_utc_timestamp` when `time_zone` is set; without one the
NTZ form of `try_cast(c AS TIMESTAMP_NTZ)`, or NULL when `needs_offset` is set. Regular expressions are written without backslashes, whose meaning depends on a Spark setting. Never `try_cast(c AS TIMESTAMP)` without an offset: that reads the text in the session's zone.

A column with a collation (Spark 4) is wrapped as `decode(encode(c, 'UTF-8'), 'UTF-8')`: `concat_ws` fails on mixed collations, and text must be compared exactly.

Never format a timestamp with `date_format` or convert it through the session time zone: clock changes make some
readings impossible and silently move them by an hour.

FLOAT text, with `a = abs(CAST(c AS DOUBLE))`, `e0 = CAST(floor(log2(a)) AS INT)`, `q = (a / pow(2D, e0))` and
`e = (e0 + CASE WHEN q >= 2D THEN 1 WHEN q < 1D THEN -1 ELSE 0 END)`, which corrects rounding in `log2`:

```sql
CASE WHEN c IS NULL THEN NULL WHEN isnan(c) THEN 'NaN'
     WHEN a = CAST('Infinity' AS DOUBLE) THEN CASE WHEN c < 0 THEN '-Infinity' ELSE 'Infinity' END
     WHEN a < 2.2250738585072014E-308D THEN '0'
     ELSE concat(CAST(e AS STRING), ':', CASE WHEN c < 0 THEN '-' ELSE '' END,
                 CAST(CAST(a / pow(2D, e) * 4503599627370496D AS BIGINT) AS STRING)) END
```

- Row text: `concat_ws('\uFFFF', coalesce(text, '\uFFFE'), ...)`, written with the `\u` escapes. Hash: `sha2(encode(row_text, 'UTF-16LE'), 256)`, in UTF-8 `sha2(CAST(row_text AS BINARY), 256)`; already lower-case hex.
  `encode` turns bytes that aren't valid text into U+FFFD, the cast keeps them.
- Bucket: `CAST(conv(substr(kh, 1, 4), 16, 10) AS INT) % n`. Checksum: `SUM(CAST(conv(substr(rh, 1, 14), 16, 10) AS DECIMAL(20,0)))`.
- `rows` is `COUNT(*)`; `nulls` is `COUNT(*) - COUNT(c)`, on the column itself; `sum` of BOOLEAN is `SUM(CAST(typed AS BIGINT))`;
  `length` is `SUM(CAST(octet_length(encode(typed, 'UTF-16LE')) div 2 AS BIGINT))` for TEXT, in UTF-8 `SUM(CAST(octet_length(typed) AS BIGINT))`, and `SUM(CAST(octet_length(typed) AS BIGINT))` for BINARY.
- Literals: instant `TIMESTAMP'2026-12-24T17:45:00Z'`, naive `TIMESTAMP_NTZ'2026-12-24T17:45:00'`, `DATE'2026-12-24'`. Text escapes
  backslash and quote with a backslash (doubling a quote joins two strings in Spark 3.5). Names are in backticks, doubled inside.
- A pinned table is `` `a`.`b` VERSION AS OF 12 ``.
- Types: `tinyint` goes up to 127. `string`, `varchar(n)`, `char(n)` (fixed). `timestamp` is an instant with scale 6, `timestamp_ntz`
  a clock reading with scale 6. `array`, `map`, `struct`, `variant`, `interval`, `void` and anything not listed are OTHER.

### PostgreSQL (`postgres.py`, class `PostgresSql`)

PostgreSQL 12 or later, UTF-8 only. It has no TRY_CAST, and one value that can't be converted ends the whole query. So every conversion that could raise sits in a
`CASE` behind a condition that only lets values through that can't raise. `v` below is the value, `[[...]]` the condition.

| Family | `typed` | `text` |
|---|---|---|
| NUMBER | from a whole-number type `round(c::numeric, s)`; from `numeric` the same with `[[c > -1e(38-s) AND c < 1e(38-s)]]`; from FLOAT `round(c::float8::text::numeric, s)` with the same limits; from TEXT `round(c::numeric, s)` behind a pattern and the limits; from BOOLEAN through `int` | `(typed)::text`; whole-number types at scale 0: `c::text` |
| BOOLEAN | `c::int`; from TEXT the words of the T-SQL table | `(typed)::text` |
| DATE | `c - DATE '1970-01-01'` `[[isfinite(c)]]` | `(typed)::text` |
| TIMESTAMP | `EXTRACT(EPOCH FROM date_trunc('second', x))::bigint * 1000000 + EXTRACT(MICROSECONDS FROM x)::bigint % 1000000` `[[isfinite(c)]]`, where `x` is `c`, or `c AT TIME ZONE 'zone'` for `timestamptz` ('UTC' by default); from DATE days times 86400000000; from TEXT behind a pattern | `(typed)::text` |
| TIME | whole seconds and microseconds of the time in the same way; from TIMESTAMP and TEXT too | `(typed)::text` |
| TEXT | `c::text`; `rtrim(c::text, ' ')` with `trim` | same |
| GUID | `c::text`; from TEXT `lower(rtrim(c::text, ' '))` | same |
| BINARY | `c` | `upper(encode(c, 'hex'))` |
| FLOAT | `c::float8`; from TEXT behind a pattern and limits | exact bits, below |

- NaN and the infinities can't be a decimal, a date or a date-time. They become NULL in `typed` and `?NaN`, `?infinity` in `text`, so a sum isn't poisoned and the
  value isn't taken for NULL. NaN sorts above every number in PostgreSQL, so the limits catch it. `numeric` columns therefore can fail, unlike in the other engines.
- `EXTRACT` gives a float before version 14, and a float can't hold microseconds of a far date. Hence the split into whole seconds and microseconds.
- Text counts as a number as an optional sign, digits and an optional decimal point, with an optional exponent of up to 3 digits (Spark reads that too), spaces around it allowed.
  Text counts as a date-time or time as in section 5. The pattern must also rule out days that don't exist (31 April, 29 February outside leap years) and
  year 0. A 7th decimal is cut before the conversion, because PostgreSQL would round it and the other engines cut it.
- FLOAT text, with `b = ('x' || encode(float8send(abs(v)), 'hex'))::bit(64)::bigint`: `NaN`, `Infinity`, `-Infinity` and `0` as in Spark, otherwise
  `b / 4503599627370496 - 1023`, `:`, the sign and `b % 4503599627370496 + 4503599627370496`.
- Row text: `concat_ws(E'\uFFFF', coalesce(text, E'\uFFFE'), ...)`. A function takes at most 100 arguments, so nest it for wide tables. Hash: `sha256(convert_to(row_text, 'UTF8'))`,
  a `bytea`; hex is `encode(h, 'hex')`, a constant is `decode('...', 'hex')`.
- Bucket: `(get_byte(kh, 0) * 256 + get_byte(kh, 1)) % n`. Checksum: `SUM(('x' || substr(encode(rh, 'hex'), 1, 14))::bit(56)::bigint)`.
- PostgreSQL moves the expressions of a subquery into the outer query and calculates a hash again wherever its name is used. `OFFSET 0` at the end of the subquery stops that.
- Chosen buckets: a lookup, one byte for each bucket: `get_byte(decode('0001...', 'hex'), bucket) = 1`.
- Literals: `TIMESTAMP '2026-12-24 17:45:00'`, `TIMESTAMPTZ '2026-12-24 17:45:00+00'`, `DATE '2026-12-24'`. Text in single quotes, doubled inside, as `E'...'` with
  doubled backslashes when it holds one. Names in double quotes, doubled inside; they are case-sensitive.
- Types come from `format_type`: "numeric(10,2)", "character varying(20)", "timestamp(3) without time zone", "double precision". `numeric` without a precision is NUMBER with scale 6 and
  no `whole_max`. `money` is scale 2. `char(n)` is `fixed`. `timestamptz` is an instant. json, jsonb, xml, enums, inet, cidr, macaddr, citext and name are TEXT without a length. A domain counts as
  its base type. Arrays, ranges, interval, `timetz`, bit strings, geometric types and anything not listed are OTHER.

As built and tested on PostgreSQL 14 and 19. Where this list differs from the text above, the list counts:

- No expression may depend on a session setting, because a pipeline runs each query in a session nobody can configure. So no value is written with a cast to text whose form follows DateStyle, TimeZone or extra_float_digits.
- NUMBER from FLOAT: `round(d, s)` behind `v > -1e(38-s) AND v < 1e(38-s)`, where d is `v::text::numeric` when `current_setting('extra_float_digits')::int > 0` (the text is then the shortest decimal, at a fifth of the cost), and otherwise the first of `to_char(v, '9.99999999999999EEEE')` (15, 16, 17 digits) that reads back as v; below 1e-300 it is 0. From numeric and money the limit is
  `99..9.99..95` (38-s nines, s nines, 5), the first value that rounds up to 10^(38-s).
- Sum, minimum and maximum of FLOAT are returned as text with 17 digits, NaN and the infinities as words, because a float8 result is rounded when extra_float_digits is low.
- Microseconds are read from `timestamp_send(x)` and `time_send(t)` as `('x' || encode(..., 'hex'))::bit(64)::bigint`, plus 946684800000000 for a timestamp. Guards: finite and before year 294247; a timestamptz also not before 4700 BC; a time below 24:00.
- The original text of a failed conversion is `'?' || ...` inside `coalesce`: the float bits, `year-mm-dd` for a finite date, `to_char` in UTC for a finite date-time, the plain cast for infinity, `concat(c)` for char(n) and inet.
- Text as number: at most 1,000 characters, digits are [0-9] only. Text as float: an exponent of up to 4 digits; beyond the float range it is Infinity or 0. Patterns match under COLLATE "C".
- Bucket: `('x' || encode(substr(kh, 1, 2), 'hex'))::bit(16)::int % n`. Checksum: `('x' || encode(substr(rh, 1, 7), 'hex'))::bit(56)::bigint`. PostgreSQL calculates an expression again wherever its name is used, so both name their hash once, without
  OFFSET 0. Without keys both hashes are one, taken once through `FROM t, unnest(ARRAY[hash]) AS dqparity0(dqparity_hash)`.
- Types: the text of format_type; an enum arrives as `enum`, a domain as its base type. `"char"`, oid and timetz are OTHER. numeric with more than 38 whole digits has no whole_max.
- Limits: the sum of double precision can overflow, and that column's totals then end as an error; money is taken to have 2 decimals.

### MySQL and MariaDB (`mysql.py`, class `MySql`)

One dialect for MySQL 5.7 and later and MariaDB 10.6 and later, both encodings. A failed conversion gives 0 or the largest value with only a warning, so conversions
sit behind conditions here as well.

| Family | `typed` | `text` |
|---|---|---|
| NUMBER | `CAST(c AS DECIMAL(65,s))`; from FLOAT or DOUBLE directly from the double (by way of CHAR, MySQL 8 drops digits of small negative numbers) `[[ABS(v) < 1e(38-s)]]`; from TEXT behind a pattern (ASCII digits, an exponent of up to 3 digits) and digit limits | `CAST(typed AS CHAR)`; whole-number types at scale 0: `CAST(c AS CHAR)` |
| BOOLEAN | `c + 0` for `bit(1)`; from TEXT the words of the T-SQL table | `CAST(typed AS CHAR)` |
| DATE | `DATEDIFF(c, '1970-01-01')` | `CAST(typed AS CHAR)` |
| TIMESTAMP | DATETIME `TIMESTAMPDIFF(MICROSECOND, '1970-01-01', c)`; TIMESTAMP `CAST(NULLIF(UNIX_TIMESTAMP(c), 0) * 1000000 AS SIGNED)`; from DATE days times 86400000000; from TEXT behind a pattern | `CAST(typed AS CHAR)` |
| TIME | `HOUR`, `MINUTE`, `SECOND`, `MICROSECOND` (MariaDB's `TIME_TO_SEC` has decimals) `[[from 00:00:00 to before 24:00:00]]`; from the others alike | `CAST(typed AS CHAR)` |
| TEXT | `CONVERT(c USING utf8mb4)`; `RTRIM(...)` with `trim`, and always for `char` (`PAD_CHAR_TO_FULL_LENGTH`) | same |
| GUID | `LOWER(RTRIM(CONVERT(c USING utf8mb4)))`, also for MariaDB's `uuid` | same |
| BINARY | `c` | `HEX(c)` |
| FLOAT | `CAST(c AS CHAR) + 0e0` for a `float` column (`six_digits`), else `c + 0e0` (`CAST(c AS DOUBLE)` needs 8.0.17) | exact bits, calculated as in Spark |

- Zero dates ("0000-00-00", "2024-00-15") give NULL in `typed` and `?0000-00-00` in `text`. `UNIX_TIMESTAMP` reads a zero TIMESTAMP as 0, a moment the type can't hold otherwise. So DATE,
  DATETIME, TIMESTAMP and TIME columns can fail here.
- TIMESTAMP is an instant with `utc_only`: `UNIX_TIMESTAMP(c)` gives the stored moment whatever the session's zone, but named zones only work where someone loaded the zone tables.
  The cut-off on such a column compares `UNIX_TIMESTAMP(c)` with a number, because a date-time literal would be read in the session's zone.
- A DECIMAL has at most 30 decimals. Above scale 30 the text is filled up with zeros. A value that rounds to zero must read `0.00`, not `-0.00`.
- Every piece of the row text goes through `CONVERT(... USING utf8mb4)`: MySQL refuses to join text of two collations. Patterns and word lists are matched under `COLLATE utf8mb4_bin`.
  Regular expressions use only what the three engines (Henry Spencer's, ICU, PCRE) share: no lookahead, no backslashes.
- Row text: `CONCAT_WS(_utf8mb4 X'EFBFBF', IFNULL(text, _utf8mb4 X'EFBFBE'), ...)`. Hash: `SHA2(CONVERT(row_text USING utf8mb4), 256)` or `USING utf16le`; already lower-case hex. A row whose
  text is longer than the server's `max_allowed_packet` can't be hashed: that must end in an error, not in a match.
- Bucket: `MOD(CAST(CONV(LEFT(kh, 4), 16, 10) AS UNSIGNED), n)` (sql_mode ORACLE refuses `%`). Checksum: `SUM(CAST(CONV(LEFT(rh, 14), 16, 10) AS UNSIGNED))`. Chosen buckets: `SUBSTRING('0110...', bucket + 1, 1) = '1'`.
- Literals must mean the same under every `sql_mode`: text as `_utf8mb4 X'...'`, date-times as `TIMESTAMP '...'`, names in backticks, doubled inside.
- Types come from `information_schema.columns.column_type`: "int(10) unsigned", "decimal(10,2)", "enum('a','b')", "datetime(6)". Unsigned types have their own `whole_max`. `tinyint(1)` is a NUMBER; the schema check
  accepts it as BOOLEAN, which is how Fabric loads it. `bit(1)` is BOOLEAN, `year` a NUMBER up to 2155. json, enum and set are TEXT. `char(n)` is `fixed`. Spatial types, `bit(n)` above 1, `vector` and
  anything not listed are OTHER. `zerofill` implies unsigned.
- No result depends on a session setting (sql_mode, character sets, time zone, group_concat_max_len, div_precision_increment, max_sort_length, lc_time_names).
- `How.six_digits` on anything but a plain `float` column: k = 5 - FLOOR(LOG10(ABS(v))), then `CONCAT(CAST(ROUND(v * 10^k) AS SIGNED), 'e', -k) + 0e0`, NULL and 0 first.
- Every RTRIM and TRIM is `IFNULL(RTRIM(x), LEFT(x, 0))`: MariaDB's sql_mode ORACLE gives NULL for an empty result.
- Row text: each piece is `IFNULL(text, IF(c <=> NULL, marker, error))`, and `CONCAT_WS` is wrapped likewise: over `max_allowed_packet` the server gives NULL, which becomes an error.
- Text with an offset and a `time_zone` is converted by `CONVERT_TZ` only from 1970-01-02 to 2037-12-31 (outside its range it returns the input unchanged), and needs the server's zone tables; otherwise `?`.
- `buckets_query` without keys puts `LIMIT 18446744073709551615` in a subquery, so that each row is hashed once. Elsewhere merging is faster.
- Limits: MySQL has no infinity, so the text '1e999' is `?1e999` and a difference. An expression over TIMESTAMP columns in a `query` follows the session's zone.

## 7. Checks (`checks.py`)

```python
def check_schema(spec: CheckSpec, pairing: Pairing) -> CheckResult

@dataclass
class Totals:
    metrics: list[tuple[str | None, str]]     # (pair name, metric), first is always (None, "rows")
    source: dict[tuple[str | None, str], Any] # normalised values
    target: dict[tuple[str | None, str], Any]
    errors: dict[tuple[str | None, str], str]
    source_sql: str
    target_sql: str
    seconds: float

def read_totals(source: Side, target: Side, pairs: Sequence[Pair], window: Window) -> Totals
def check_row_count(spec, totals: Totals, changed_since: int | None) -> CheckResult
def check_totals(spec, totals: Totals, pairs, changed_since: int | None, *, show_values: bool) -> CheckResult
```

**schema:** a source column missing from the target fails. A target type that can't hold every source value (smaller
`whole_max`, smaller scale, shorter length) fails; for date-times only scales below 6 count, because Spark stores
6 digits. When either NUMBER has no `whole_max`, such as PostgreSQL's `numeric` without a precision, nothing is said about its size or scale. A copied source's types are `widened`: its text lengths and time precision aren't known, so a shorter or coarser target isn't a problem there. The same goes for a Spark string or binary without a length: the `rows` check finds what was really cut. A different kind of type (a number stored as text) warns, except where a lakehouse has no such type or loads it that way: MySQL's `tinyint(1)` stored as BOOLEAN, GUID stored as text of at least 36 characters, and TIME stored as TIMESTAMP or text. DATE for a TIMESTAMP source counts as "can't hold". A column that can't be compared warns, because nothing else covers it; adding it to `ignore`
accepts that. `types` replaces all of these outcomes except the missing column. Extra target columns
are listed in the message, and `extra_columns` can make them warn or fail. One `Measure` per problem.

**Totals read:** one query per side, both at the same time, holding the row count and every metric needed. Metrics: NUMBER and
FLOAT sum, min, max, nulls; BOOLEAN sum, nulls; DATE, TIMESTAMP, TIME min, max, nulls; TEXT and BINARY length, nulls; GUID
nulls. If a combined query fails, read the row count alone and then each column alone, so one bad column (for example a
sum too large for 38 digits) can't hide the rest. That column gets an ERROR measure.

**row_count:** compares rows within the tolerance.

**Empty tables:** when both sides have 0 rows, `row_count`, `duplicates`, `totals` and `rows` each warn: "Both sides have 0 rows, so nothing was compared".
A wrong filter must not look like a pass.

**duplicates** (`duplicates.py`): one query per side groups the key hashes of section 6 (`columns` of the check, else the keys, else the
whole row) and gives the keys that repeat, their rows and a checksum of those keys. It is sent together with the totals query, because
through a pipeline queries that wait together cost one step. Repeated rows are the rows beyond the first of each key. More in the target
fails, fewer warns (a load can't make them, and `row_count` or `rows` says what is missing), equal numbers with other keys fail. When
`rows` doesn't run, a failure also lists the keys that repeat most in the target (`TOP` or `LIMIT` of `sample`, with one text per key by
`MIN`, so a key repeated a million times costs one row) and how often the source has them. A failure of these queries is this check's own
ERROR; the others go on. Rows that changed after the cut-off are treated as for `row_count`.

**Choosing:** `run(metrics=...)` takes the names of `model.METRICS`, `totals` or `full`. `config.choose_metrics` keeps a check's settings where
the file has it and adds the default check where not. For `totals` only the chosen kinds are read, plus what is needed to judge them: all
of sum, min and max for a FLOAT's allowance, and the NULLs beside a sum, to hide a lone value. A table with no column for the chosen
totals warns when nothing else ran, else passes and says so. `TableResult.metrics` holds what was chosen, for the reports.

**totals:** NUMBER and FLOAT sum, min and max use the tolerance; everything else is exact. FLOAT also always allows
`1e-9 * max(|sum|, |min|, |max|)`. Message names the worst columns: "amount: sum differs by 0.01". A minimum or maximum is one row's value,
so with `show_values` off both are described as in section 8 ("number", "date"). Sums, counts, differences and NULL are
always shown, except the sums of a column with a single value on either side: there the sum is the value.

**Rows that changed after the cut-off** (`changed_since` = source rows at or after the cut-off, read only when a count or
total differs): a row updated after the cut-off leaves the source's window while the target still has its old version. If the
target has more rows than the source and the difference is at most `changed_since`, row_count and totals warn instead of
fail, and say that adding keys and the `rows` check would settle it.

## 8. Exact row matching (`rows.py`)

```python
def check_rows(spec: CheckSpec, source: Side, target: Side, pairs: Sequence[Pair], keys: Sequence[Pair], window: Window,
               row_counts: tuple[int, int], *, show_values: bool, show_keys: bool) -> RowsOutcome

@dataclass
class RowsOutcome:
    result: CheckResult
    mismatches: list[Mismatch]
    different: int          # rows that really differ (a lower bound when partial)
    in_flight: int          # rows left out because they changed after the cut-off
    partial: bool
```

1. Buckets: `min(65536, max(1, ceil(max(row_counts) / 1000)))`. Run `buckets_query` on both sides at once, with the window.
   Equal everywhere means pass: "200,000 rows match in 14 columns".
2. For differing buckets, in order, take as many as fit in `max_rows` (at least one). If some are left out the result is partial and
   messages say "at least".
3. `hashes_query` for those buckets on both sides, without the window but with its flag. Group by key hash. Per key, compare
   the row hashes that are in the window, as multisets. If they are equal, nothing differs. Otherwise each row outside the window
   explains one unmatched row on the other side; that row is in flight. (Letting it explain the whole key would hide real differences
   under a NULL or repeated key.) What remains is real: no target rows is missing, no source rows is extra,
   more target rows than source rows with every source hash present is duplicate_in_target, fewer target rows is
   missing, anything else is different. Count the rows affected.
4. Take up to `sample` keys, spread over the kinds, and read them with `values_query` on both sides at once.
5. Turn them into `Mismatch` rows: one per differing column for "different", one per key otherwise.

Without keys the whole row is the key, so a changed row shows as one missing and one extra. Say so in the message.
If buckets differ but no row does and nothing is in flight, the data moved between two reads: warn and say so.
The tolerance is a number of rows or a percentage of source rows. A partial result never passes: more differences could be in the part that wasn't read.

**Reasons** compare decoded values and give the likely cause: "NULL in target", "NULL in source", "empty text in target", "NULL in source, empty text in target" (also for numbers and dates kept as text),
"cut off after 20 characters",
"letter case differs", "spaces differ", "special characters lost" (non-ASCII replaced by `?` or U+FFFD), "same letters, different Unicode form",
"rounded to 2 decimals" or "cut to 2 decimals" (by the target column's scale when it has one), "sign reversed", "0 in target" or "0 in source" (by how much would give the other value away), "shifted by +05:30" (multiple of
15 minutes, at most 14 hours), "time of day lost", "fractions of a second lost", "can't be read as a number" (or date, and so on, when a conversion failed).
Otherwise numbers and date-times say by how much: "0.01 higher in target", "3 days earlier in target". Anything else is "differs". When a reason covers every sampled value of a column, the message says so:
"order_date: all 100 sampled rows shifted by +05:30".

With `show_values` off, values are replaced by a description that gives nothing away: "text, 12 characters", "number", "date". NULL stays NULL. With
`show_keys` off, or no keys, `keys` is `{"key_hash": "<first 16 hex digits>"}`.

## 9. Running (`runner.py`)

```python
def run(checks, settings=None, *, variables=None, results=None, raise_on_fail=None, max_parallel: int | None = None, spark=None,
        verbose=True) -> RunResult
def run_table(spec: TableSpec, opener: Callable[[SideSpec], Side]) -> TableResult
def resolve_cutoff(cutoff: CutoffSpec, source: Column, target: Column, now: datetime, time_zone: str) -> tuple[Any, Any]
```

1. Load settings and checks. Every config problem surfaces before any query runs.
2. Sign in once to every connection the tables use (`sign_in`), all at the same time. It returns the connection with everything found out about it, and that one is
   used from here on. If signing in fails, wait 10 seconds and try once more, but not after `LoginFailed` or `ConfigError`. If it still fails, every table on that connection gets the error as its `setup`
   result at once, without another attempt or re-check. Otherwise each table would send a wrong password again, and servers lock a
   login or block an address after a few of those, or would wait a minute, twice, for a server that can't be reached.
   With `verbose`, print each connection's `note`: "shop: read through a pipeline, because ...".
3. For each table, on up to `max_parallel` threads: open both sides, read columns, pair them, work out the cut-off, run the
   checks in order of cost (schema, then one totals read for row_count and totals together with the duplicates queries, then rows), close both sides.
   An exception becomes an ERROR check result with `describe(error)` as its message; other tables carry on. Errors before the first check are reported as `setup`.
   - `max_parallel` is 4 by default, and 10 when a connection is read through a pipeline: a step takes half a minute there, however many queries it holds.
   - Both sides' columns and, when the cut-off has a `lag`, the source's clock are read at the same time, so that a pipeline needs one step for them.
   - Before anything is read, both sides' dialects get the encoding they share: `side.dialect = side.dialect.using(shared_encoding(source.dialect, target.dialect))`.
4. A table that fails or errors is run once more after `recheck_wait`, on fresh connections and versions with the same cut-off,
   and the second result counts. Skip this when only the schema check failed.
5. If the rows check found no real difference and some rows in flight, failing row_count and totals results become PASS with
   "explained by N rows that changed after the cut-off". For totals this needs the rows check to have compared every column that totals did.
6. Save results, then print the summary, then raise `CheckFailed` if any table with `stop_on_fail` failed or errored.
   `raise_on_fail` overrides that for the whole run. `CheckFailed.result` holds the `RunResult`. Results are saved even when the run fails.

**Cut-off:** worked out once, from the source server's own clock, cut to whole seconds, and used on both sides. `now()` minus `lag` gives a clock reading R (the
server's local time) and an instant I. A clock-reading column uses R; an instant uses I. When the source is a clock reading and the target
an instant, the target uses R read in `time_zone`, because that is how the values were loaded. The other way round, the target uses I converted to
`time_zone`, without the offset. DATE columns use the date
of R, so the current day is left out. An `at` without an offset is a clock reading in the source; with an offset it is converted to
`time_zone` first. A number column needs a number in `at`.

More about the cut-off, as built:

- "Now" is read in `time_zone` when one is set, and otherwise in the server's own zone: Azure SQL always runs in UTC, whatever zone its values are in. An `at` without an offset is a reading in the same zone.
- A text column can be the cut-off column too. Its values are converted as in section 5 and compared as microseconds since 1970: moments when the source holds moments, otherwise clock readings.
- The clock is read together with the columns for every cut-off but one at a number.

## 10. Connections (`connections/`, `platforms.py`)

```python
# platforms.py
@dataclass(frozen=True)
class Platform: name: Literal["fabric", "databricks", "local"]; workspace: str | None; notebook: str | None; run_ref: str | None
def detect() -> Platform
def get_spark(spark=None)                      # given session, else active one, else getOrCreate on Fabric and Databricks, else None
def read_secret(reference: Mapping[str, str]) -> str
def local_path(path: str | Path) -> Path       # on Fabric "Files/x" means /lakehouse/default/Files/x; refused when that folder has no Tables, so no lakehouse is behind it
# connections/__init__.py
def sign_in(connection: ConnectionSpec, spark=None) -> ConnectionSpec      # raises when the connection can't be used
def open_client(connection: ConnectionSpec, spark=None) -> SqlClient       # connection: as sign_in returned it
def open_side(side: SideSpec, settings: Settings, spark=None) -> Side      # settings.connections: as sign_in returned them
def side_class(connection: ConnectionSpec) -> type[DatabaseSide]           # SqlServerSide, PostgresSide or MySqlSide
# connections/auth.py
def sql_token(auth) -> str | None              # an Entra token for https://database.windows.net/, or None for a login
def sql_login(auth) -> tuple[str, str] | None  # user and password
def notebook_token(audience: str) -> str       # Fabric: the token of whoever runs the notebook; "pbi" for the REST API, "storage" for OneLake
```

- Fabric: `import notebookutils` works and `notebookutils.runtime.context` has `currentWorkspaceId`, `currentWorkspaceName`, `currentNotebookName`, `activityId`,
  `defaultLakehouseId`, `defaultLakehouseWorkspaceId`. Databricks: the environment variable `DATABRICKS_RUNTIME_VERSION` is set.
- Entra token: on Fabric `notebookutils.credentials.getToken("https://database.windows.net/")` (the `pbi` audience works for a SQL
  database but not for a warehouse); elsewhere `azure.identity.DefaultAzureCredential` when installed; otherwise an error listing the other
  `auth` forms. A service principal's token comes from `https://login.microsoftonline.com/<tenant>/oauth2/v2.0/token` with the standard
  library. Tokens last about an hour, so get one per connection and cache it until 5 minutes before it expires.
- Secrets: `notebookutils.credentials.getSecret(vault, name)` on Fabric, `dbutils.secrets.get(scope, key)` on Databricks, `os.environ`.
  Fabric connection: `notebookutils.connections.getCredential(id)["credential"]` is JSON with a `credentialData` list of name and value. It works for cloud connections with a user name and password,
  a key or a service principal that allow notebooks and are added to the notebook in its Connections pane (else "Artifact Connection ... does not exist"), not for OAuth 2.0 and not for gateways.
  The `id` is the notebook's own one for the connection, shown by Copy ID in the Connections pane; the connection's usual ID gives "Artifact Connection ... does not exist", also when it is connected.
  Nothing documented lists these IDs, but the answer's `datasourceId` is the usual ID. So when `fabric_connection` is an ID that Fabric's API doesn't know, `linked_connection` finds the connection behind it,
  which is then read directly. A user without a password has no `password` in `credentialData`. A gateway is told by `connectivityType`: Fabric names a `gatewayId` for a cloud connection too.

### Signing in: which way a connection is read

`sign_in` finds a way, tries it with `SELECT 1 AS n`, and returns the connection with everything filled in. Nothing after it needs to ask again.

1. `unity_connection` and `server`: open the client, ask, close, and return the connection as it is.
2. `fabric_connection`: look the connection up (`Fabric().connection(...)`) and fill in `fabric_connection` (the ID), `fabric_type`, `server`, `port`, `database` (the setting wins over the connection's path) and
   `type`: `SQL`, `AzureSqlMI`, `AmazonRdsForSqlServer` are sqlserver; `PostgreSQL`, `AzurePostgreSQL` are postgres; `MySql`, `AzureDatabaseForMySQL`, `MariaDBForPipeline` are mysql; all others have no dialect (None).
   Then:

| Case | Way |
|---|---|
| no dialect, or `driver: copy` | **copy** (`driver="copy"`). Nothing is tried now; the first copy shows whether it works |
| the connection uses a gateway, or `driver: pipeline` | **pipeline** (`driver="pipeline"`) |
| `driver: auto` | **direct**, with `auth={"fabric_connection": id}`. On `ConfigError` (driver not installed, stored sign-in not readable, server's name unknown here) or `Unreachable`: pipeline |
| a named driver | direct, and nothing else |

- `LoginFailed` never leads to another way: the same password would be sent again. Its message adds that `driver: pipeline` reads the way the load does.
- `note` says why a pipeline or a copy is used: "read through a pipeline, because the Fabric connection uses a gateway", "read through a pipeline, because the notebook can't connect by itself (<the error>). Set driver: pipeline to skip
  the attempt", "copied to the lakehouse first, because dqparity can't query Oracle itself". No note for `driver: pipeline` or `copy` in the settings file.

`open_client` picks by what is filled in: `unity_connection`, then `driver == "pipeline"`, then the type's own client. For sqlserver `auto` means ODBC when a driver is installed, else JDBC when there is a Spark session.
`open_side` returns `CopiedSide` for `driver == "copy"`, `side_class(connection)(open_client(...), relation, label)` for other connections, and `SparkSide` without one.

- For a type with a dialect, a database named neither in the connection's path nor in the settings is a `ConfigError`, also with `driver: copy`. The gateway row wins over a named driver. A named driver of another database (odbc for MySQL) is a
  `ConfigError`. When the direct way and then the pipeline fail, the error has the pipeline's kind and ends with why the direct way failed.
- A pipeline can choose a database only on SQL Server. For PostgreSQL and MySQL, a `database` that isn't the connection's own is a `ConfigError` on the pipeline and copy ways.
- `open_client` refuses `driver == "copy"`, which only `open_side` can read.
- `unity_connection` uses `remote_query`, which needs Databricks Runtime 18 LTS or a current SQL warehouse, USE CONNECTION on the connection, and on a dedicated cluster also MANAGE. `database =>` is right for the three types with a dialect.

### Shared parts (`base.py`)

- `SqlClient`: `rows(sql)`, `describe_query(sql)` (name, native type and nullability of each column a query returns), `close()`. A client is used by several threads, so it takes one query at a time.
- `Failure(pattern, text, kind)` and `failure(connection, error, known, secrets)`: each database lists the errors it is known for, most specific first. The message shown is "<connection>: <text> The server said: <masked message>".
  `kind` is `LoginFailed` when the server refused the sign-in, `Unreachable` when no safe connection to the server could be made from here (name, port, firewall, time-out, TLS), otherwise `ConnectionFailed`.
- `DatabaseSide(client, relation, label)`: `columns()`, `now()`, `rows()`, `close()`. A subclass gives `dialect`, `known`, `_clock` (a query for the server's local time and UTC as ISO text), `_described()`, and
  the class methods `tables(client, schema)` (every table with its columns) and `primary_keys(client, schema)`, each with one query for the whole schema.
- `connect_patiently(connect, is_temporary, waits, sleep)` retries while the server says that it can't take the connection yet, for at most 90 seconds. `check_server_exists(connection, host)` turns a name that doesn't exist into a `ConfigError` at once.
- `UnityClient(spec, spark, known)`: `SELECT * FROM remote_query('<connection>', database => '<db>', query => '<sql>')`, quoted as Spark text, for the three types with a dialect. What Databricks itself can refuse (no `remote_query` before Runtime 18 LTS, no USE CONNECTION, no such connection) has its own sentences.

### SQL Server (`sqlserver.py`)

- `OdbcClient`: `pyodbc` with "ODBC Driver 18 for SQL Server" (or 17), else `mssql_python`. The token goes in `attrs_before={1256: struct.pack(f"<I{n}s", n, token_utf16le)}`.
  Values in the connection string are wrapped in braces, with `}` doubled. App name `dqparity`. With `pyodbc` and a token, `Description` holds the first 16 hex digits of the token's SHA-256: the ODBC driver manager
  finds a pooled connection by its string and ignores the token, so without it one identity could get a connection that another one opened. After connecting: `SET LOCK_TIMEOUT 30000`, `SET DEADLOCK_PRIORITY LOW`, and, when the database allows it (`snapshot_isolation_state = 1` in `sys.databases` for `name = DB_NAME()`, or a warehouse; on Azure SQL `DB_ID()` can differ from `database_id` there),
  `SET TRANSACTION ISOLATION LEVEL SNAPSHOT` in autocommit mode, then autocommit off, so every query of a table sees the same data and takes no locks. Close with a rollback.
  Look the server's name up first. A name that doesn't exist, which includes a server in a private network that this one can't see, is a `ConfigError` at once;
  the driver would take its whole login timeout to say so. Only for plain host names (not `(local)`, `.` or an IPv6 address), and not when the lookup itself fails
  for the moment. The login timeout is 30 seconds. Retry a failed connection on 40613, 40197, 40501, 49918, 49919, 49920, 10928, 10929, 10053, 10054 and 10060 with waits of 2, 4, 8, 16 and 32 seconds, for at most 90 seconds:
  a paused serverless Azure SQL database needs up to a minute to wake. A refused token is tried once more, because Fabric has refused a good one for a moment;
  a refused password never, because that can lock the account.
- `JdbcClient`: `spark.read.format("jdbc")` with `query`, the driver class `com.microsoft.sqlserver.jdbc.SQLServerDriver` and `accessToken` or `user` and `password`. No snapshot.
- Columns: `sys.dm_exec_describe_first_result_set(N'SELECT * FROM ...', NULL, 0)` for tables and queries (`name`, `system_type_name`, `is_nullable`; a row
  with `error_message` means the table or query is wrong). It is a plain SELECT, so it also works through a pipeline. A warehouse (`SERVERPROPERTY('EngineEdition')` 11) doesn't have it: use `sys.columns` joined to `sys.types`
  (`max_length` is in bytes, -1 means max), and for a query the ODBC cursor's description of `SELECT TOP 0`. Warehouse system names are case-sensitive.
- Clock: `SELECT CONVERT(nvarchar(30), SYSDATETIME(), 126), CONVERT(nvarchar(30), SYSUTCDATETIME(), 126)`; the difference, rounded to a minute, is the server's offset.

### PostgreSQL (`postgres.py`: `PostgresClient`, `PostgresSide`)

- `psycopg` 3. Missing: a `ConfigError` with the command that installs it (`%pip install "psycopg[binary]"`, or add it to the environment). Connect with keyword arguments, never a hand-built string: `host`, `port` (5432), `dbname`, `user`,
  `password`, `connect_timeout=30`, `application_name="dqparity"`, `gssencmode="disable"` (otherwise it can take the place of TLS), `client_encoding="utf8"`, `autocommit=True`, and

  | Settings | `sslmode` |
  |---|---|
  | `encrypt` (default) | `verify-full` with `sslrootcert`: `ca_file`, else the first of `/etc/ssl/certs/ca-certificates.crt`, `/etc/pki/tls/certs/ca-bundle.crt` that exists, else `certifi.where()`. Not `system`: the wheel's own OpenSSL looks in a folder of its own. A `ca_file` that doesn't exist is a `ConfigError` |
  | `trust_server_certificate: true` | `require` with `sslrootcert` set to a path that can't exist, so that a `~/.postgresql/root.crt` doesn't bring the check back; with a `ca_file` `verify-ca`, which checks the authority and not the name |
  | `encrypt: false` | `disable` |

- Server and database are required, and sign-in is by user and password only. A name mismatch says to add `trust_server_certificate: true` to `ca_file`.
- After connecting: `SET lock_timeout = '30s'`, `SET idle_in_transaction_session_timeout = 0` (Spark can take long between two queries), then `BEGIN ISOLATION LEVEL REPEATABLE READ, READ ONLY`, so that every query of a table sees the same data and nothing can be written. A failed query would end the transaction, so each
  query runs in a savepoint (`with connection.transaction():`). Close with a rollback. Only one statement per query may be possible, even with a semicolon in it (`cursor.stream`, which uses the extended protocol; 1000 rows at a time with libpq 17 or later).
- Errors raised while connecting have no SQLSTATE, so all failures are recognised by the server's English text; at query time the SQLSTATE is added to the message as SQL Server's number is: "... (42P01)". Show `error.diag.message_primary` when there is one, because `str(error)` also holds
  DETAIL, CONTEXT and a copy of the query. Retry: too many clients, starting up, not yet accepting connections, connection refused or closed. Never after a refused password, a pg_hba refusal or a time-out.
- Columns of a table: one query on `pg_attribute`, `pg_class`, `pg_namespace`, `pg_type` with `format_type(atttypid, atttypmod)`, `attnotnull`, in order of `attnum`, without dropped columns. A domain, also one over another domain, is passed on as its base type, an enum as `enum`
  (`format_type` gives only its own name). A name without a schema is looked up in the search path (`to_regclass`). The same query returns `server_version_num` and `server_encoding`: a server below 12, or a database whose encoding isn't UTF8, is a `ConfigError`.
  No rows: "The table wasn't found". Tables, partitioned tables, views, materialised views and foreign tables count. `tables` lists tables, partitioned and foreign tables, not partitions or views; `primary_keys` leaves out partitions and INCLUDE columns.
- Columns of a query: the description of `SELECT q.* FROM (SELECT 1 AS n) AS one LEFT JOIN (<query>) AS q ON FALSE`, one row without running the query (a streamed result without rows has no columns). `format_type` turns the type numbers and modifiers into the same names in a second query, which also checks version and encoding. Nullable is always true.
- Clock: `clock_timestamp()` as local time in the session's zone and in UTC.

### MySQL and MariaDB (`mysql.py`: `MySqlClient`, `MySqlSide`)

- `pymysql`. Missing: a `ConfigError` with `%pip install pymysql`. `host`, `port` (3306), `database`, `user`, `password` as UTF-8 bytes (a `str` is sent as latin-1), `connect_timeout=30`, `read_timeout=30` and `write_timeout=30` (`connect_timeout` covers only TCP; after
  connecting the read time-out is raised to 3600 s through pymysql's private `_read_timeout`), `program_name="dqparity"`, `charset="utf8mb4"`, `autocommit=True`, and a context of our own: `ssl.create_default_context(cafile=ca_file)`, with `check_hostname` off for `trust_server_certificate`, and then `CERT_NONE` unless there is a `ca_file`, or `ssl_disabled=True` for `encrypt: false`. (`ssl_verify_identity` without `ssl_ca` doesn't check the server's name.) `VERIFY_X509_STRICT` is taken off, because Python 3.13 rejects MySQL's own certificates with it.
- Only a user name and password sign in; a token is a `ConfigError`. A missing `cryptography` or `pynacl` (pymysql's `RuntimeError`) is a `ConfigError` with the install command.
- After connecting: `SET SESSION TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY` (for the session too, because a statement such as CREATE TABLE ends a transaction and would otherwise run), `SET SESSION lock_wait_timeout = 30`, `SET SESSION innodb_lock_wait_timeout = 30`, `START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY`. The snapshot covers InnoDB tables only. Close with a rollback.
- Errors are `(number, message)`: the number is added at the end, "... (1146)", and failures are recognised by it. Never retry 1045 (refused). Retry 1040, 1053, 1203, and 2003, 2006 and 2013 unless the cause is the server's name or certificate, or a time-out (each try takes 30 s, and the pipeline waits for the last one); too many broken
  attempts get this address blocked (1129), so stay within `RETRY_WAITS`.
- Columns of a table: `information_schema.columns` (`column_type`, `is_nullable`) for the table's schema, or `DATABASE()` without one, in `ordinal_position` order. No rows: "The table wasn't found". A table spelled exactly as asked wins over one that differs in case. `tables` lists base and system-versioned tables, not views. Columns of a query: the cursor's description of `SELECT * FROM (<query>) AS q LIMIT 0`, with the type
  worked out from the type number, flags, length and scale. Enum and set come out as `varchar(n)`, every spatial type as `geometry`, without display widths. MariaDB gives `NOW()` as a timestamp, so such a column counts as an instant.
- Clock: `NOW(6)` and `UTC_TIMESTAMP(6)`.

### Fabric's REST API (`fabric.py`)

```python
@dataclass(frozen=True)
class FabricConnection: id: str; name: str; type: str; path: str; gateway: bool      # path such as "server;database"

class Fabric:                                        # ConfigError outside Fabric
    workspace: str; lakehouse: str | None; lakehouse_workspace: str | None           # of the running notebook
    def connection(self, wanted: str) -> FabricConnection                            # by ID or name
    def item(self, kind: str, name: str, workspace: str | None = None) -> str | None # an item's ID by its type and name
    def pipeline(self, name: str, definition: Mapping[str, Any]) -> str              # creates or updates the pipeline, returns its ID
    def start(self, pipeline: str, parameters: Mapping[str, Any]) -> str             # returns the run's ID
    def runs(self, pipeline: str, workspace: str | None = None) -> list[dict[str, Any]]                        # its latest runs, newest first
    def run_state(self, pipeline: str, run: str) -> tuple[str, str | None]           # status, and why it failed
    def activities(self, run: str, since: datetime, until: datetime | None = None, workspace: str | None = None) -> list[dict[str, Any]]   # all pages
    def read_file(self, path: str) -> bytes          # of the default lakehouse, path below Files/
    def delete(self, path: str) -> None              # a file or folder of the default lakehouse
```

- Standard library only (`urllib.request`), tokens from `auth.notebook_token`: "pbi" for `https://api.fabric.microsoft.com/v1/`, "storage" for `https://onelake.dfs.fabric.microsoft.com/<workspace>/<lakehouse>/Files/...` (reading there is current at once, the notebook's mounted folder is cached).
- Answer 429: wait as long as `Retry-After` says, at most 15 minutes in all for one request. 5xx and broken connections: try again a few times, but a `POST` that starts a run or creates an item isn't sent again; reading activity runs and `updateDefinition` are. Lists follow `continuationUri` or `continuationToken`.
- 401, 403 and 404 become sentences that name what was asked for and the access it needs. Only the answer's error code is shown. Saving a pipeline whose connection the user can't use is refused (HTTP 400), which says to have it shared. Names are matched exactly, then ignoring case.
- A connection's name that several connections have is a `ConfigError` that asks for the ID.
- A pipeline is found by its name. Its description holds a short hash of the definition, so an unchanged pipeline is used as it is and a changed one is updated. Two notebooks may create it at the same moment: a name that is suddenly taken means looking it up again.

### Queries through a pipeline (`pipeline.py`)

```python
class PipelineRuns:                                  # one per pipeline, shared by all tables of a run
    def __init__(self, fabric: Fabric, name: str, activity: Mapping[str, Any]) -> None      # the Copy that runs for each item
    def run(self, item: Mapping[str, str], mark: str) -> dict[str, Any]                     # waits for this item; returns the Copy's output, raises PipelineError with its error
def lakehouse_service(root_folder: str) -> dict[str, Any]                                   # the default lakehouse as a sink, for "Files" or "Tables"
def shared_runs(name: str, activity: Mapping[str, Any]) -> PipelineRuns                     # the one PipelineRuns of a pipeline in this notebook
def source_settings(connection: ConnectionSpec) -> dict[str, Any]                           # the Copy's source for a connection, with the query in @item().sql
class PipelineClient:                                # a SqlClient
    def __init__(self, spec: ConnectionSpec, known: Sequence[Failure]) -> None
```

- One pipeline per connection, `dqparity_query_<first 8 characters of the connection's ID>`, in the notebook's workspace: parameters `items` (array), `workspace` and `lakehouse`, a ForEach (not sequential, `batchCount` 20) around one Copy. Its source is the connection
  (`datasetSettings.externalReferences.connection`), its sink `Files/dqparity/<uuid>/answer.json` of the default lakehouse, a folder for each query, named in the item. A SQL Server database is `@item().database`, so different lakehouses and databases share a pipeline without changing it. No default lakehouse: a `ConfigError` that says to attach one.
- A run takes about half a minute whether it holds 1 query or 20, and the runner checks 10 tables at once. So queries that are asked for within 2 seconds of each other share a run: at most 20 queries, which all run at once, and 700 KB of parameters (Fabric refuses a request of 1 MB). Several runs can be under way at once, which Fabric allows for one pipeline by default.
- `mark` is a unique text in the item, such as its folder's name, by which the activity runs show which Copy belongs to it (`input.sink`). Poll the activity runs, so that a fast query returns before a slow one, and the run itself, so that nobody waits for a run that ended without an answer. Poll after 4 s until 12 s, every 2 s until 90 s, 5 s until 10 minutes, then 15 s; a run that ended gets 30 s for its activity runs to appear; after 3 hours the callers get an error.
- An answer is one JSON object per line, in the order of the query's columns, with `null` for NULL: `tuple(json.loads(line, parse_float=Decimal).values())`. Split at `\n` only, because text can hold other line separators. An empty file means no rows. Delete the query's folder afterwards, also when the Copy or the reading failed. Floats come as `Decimal`, a bit as `bool`.
- A failed Copy: `errors.pipeline_message` takes the database's own words out of `error.message`, and the pipeline's own failures (connection not usable, password refused), then the known failures of the database, explain them.
- `describe_query` isn't possible: the advice is a view, or `table` with `filter`. (SQL Server doesn't need it.)
- Numbers beyond 28 digits make the Copy fail, which is why sums, minimums and maximums come as text (section 6). The Lookup activity isn't an alternative: it cuts off at 5,000 rows without saying so and turns decimals into floats.
- Every query is billed as a Copy of 4 units for at least a minute, about 360 capacity unit seconds.
- Fabric's run history shows the parameters of a run, and so the queries with their filters, to everyone who can open the pipeline. The docs must say so.

| `fabric_type` | Source, query setting, dataset type |
|---|---|
| `SQL` | `AzureSqlSource`, `sqlReaderQuery`, `AzureSqlTable` for `*.database.windows.net`, otherwise `SqlServerSource`, `SqlServerTable`; `typeProperties.database` is set for every SQL Server type when there is a database |
| `AzureSqlMI`, `AmazonRdsForSqlServer` | `SqlMISource`, `AzureSqlMITable`; `AmazonRdsForSqlServerSource`, `AmazonRdsForSqlServerTable`; both `sqlReaderQuery` |
| `MySql`, `AzureDatabaseForMySQL`, `MariaDBForPipeline` | `MySqlSource`, `MySqlTable`; `AzureMySqlSource`, `AzureMySqlTable`; `MariaDBSource`, `MariaDBTable`; all `query` |
| `PostgreSQL`, `AzurePostgreSQL` | `PostgreSqlV2Source`, `PostgreSqlV2Table` (to be confirmed); `AzurePostgreSqlSource`, `AzurePostgreSqlTable`; both `query` |
| `Oracle` | `OracleSource`, `oracleReaderQuery`, `OracleTable` |
| others that take SQL | `Snowflake`, `AmazonRedshift`, `GoogleBigQuery`, `Db2`, `Teradata`, `SapHana` in the same way, `query`; Snowflake is `SnowflakeV2Source`, `SnowflakeV2Table`, BigQuery `GoogleBigQueryV2Source`, `GoogleBigQueryV2Object` |

A type that isn't in the table is a `ConfigError` that names it and lists the known ones.

### Copied sources (`copied.py`: `CopiedSide(SparkSide)`)

For databases without a dialect, and for any connection with `driver: copy`. A pipeline `dqparity_copy_<first 8 characters of the ID>` copies the rows of the table (with its filter) or query into a Delta table `dqparity_copy_<32 hex digits>` of the default lakehouse (the sink names no schema, so it is under `Tables/dbo/` in a lakehouse with schemas and `Tables/` otherwise), with the same table sink a load uses, and Spark does all checks on
that table. `close()` deletes its folder, also after a failed or interrupted copy; a folder that can't be deleted is named in a warning. It is read by its OneLake path, because the catalog can take a while to list a new table,
and in a session of its own (`spark.newSession()`) with the Parquet rebase modes `CORRECTED`: the Copy doesn't say which calendar its dates are in, and Spark 3.5 then refuses old ones.

- A query is sent as it is; with a filter it is `SELECT * FROM (<query>) q WHERE (<filter>)`. A table is `SELECT * FROM <table>`, plus `WHERE <filter>` when there is one: a plain name is written as it is, so that the database applies its own upper or lower case, any other in double quotes (backticks for MySQL, MariaDB and BigQuery).
- Snowflake is copied with `exportSettings` and staging (not tested). The copy can't write time-of-day columns, or two columns whose names differ only in case.
- What the copy itself changes (rounded numbers, cut digits) can't be noticed, because the load made the same change. The docs must say so.
- `version` is None: the source has none. The clock is Spark's, in UTC; for a source in another zone the docs advise `cutoff: at`.

### Spark tables (`spark_table.py`: `SparkSide`)

Spark 3.5's READ_ANCIENT_DATETIME, raised for old dates in files that a Copy wrote, is explained with the setting that solves it.
Columns from the schema of `SELECT * FROM <relation> LIMIT 0`. A table is pinned with `DESCRIBE HISTORY <table> LIMIT 1`, then checked
with a `LIMIT 0` read of that version. If either fails (a view, a table without history), it isn't pinned. Clock: `SELECT unix_micros(current_timestamp())`. `rows` returns plain tuples.

## 11. Results tables (`store.py`)

`save(run: RunResult, spark, schema: str | None, prefix: str) -> str` creates the tables when they don't exist (Delta) and appends one row set per run.

- `dqparity_runs`: run_id, started_at, finished_at, status, tables, failed, platform, workspace, notebook, run_ref, package_version
- `dqparity_checks`: run_id, checked_at, table_name, source, target, check_name, status, message, tolerance, cutoff, source_version, target_version, rechecked, not_compared, seconds, source_sql, target_sql
- `dqparity_measures`: run_id, checked_at, table_name, check_name, column_name, metric, status, source_value, target_value, difference, message
- `dqparity_mismatches`: run_id, checked_at, table_name, kind, keys (JSON), column_name, source_value, target_value, reason

Give `createDataFrame` an explicit schema. Append with `mergeSchema` so later versions can add columns. A missing schema is created.
Two pipelines can create the tables at the same moment, so a write that fails because of a concurrent change or a table that now exists is tried again.

## 12. Drafting (`drafting.py`)

```python
def draft(connection, source_schema, target_schema, folder, settings=None, *, include="*", exclude=(), target_name="{table}", overwrite=False,
          variables=None, spark=None) -> DraftReport
def draft_from_pipeline(pipeline, folder, settings=None, *, workspace=None, run=None, overwrite=False, variables=None, spark=None) -> DraftReport
```

**`draft`** writes one check file per source table that has a matching target table (ignoring case). Keys come from the primary key. A likely cut-off
column (names such as updated_at, ModifiedDate, last_modified) is suggested as a comment, not switched on. Existing files are left alone unless `overwrite`.
The connection is signed in to once (`sign_in`), and two queries (`side_class(...).tables` and `primary_keys`) serve the whole draft, whatever the number of tables and the way the connection is read.
A copied source (`driver="copy"`) can't list its tables: a `ConfigError` that points to `draft_from_pipeline`.
`DraftReport` lists files written, files left alone, source tables without a target and tables without a key, and prints as a short summary.

**`draft_from_pipeline`** (Fabric only) writes the check files for what a load pipeline really did, read from the activity runs of its latest completed run, or of `run`. They hold every Copy with all expressions filled in, also inside ForEach. The pipeline's definition isn't read.

- `pipeline` is a name or ID; `workspace` is the ID of its workspace (default: the notebook's own). For each succeeded Copy into a lakehouse table: the source connection (`source.datasetSettings.externalReferences.connection`), the source's table (`typeProperties.schema`, `table`) or query (`sqlReaderQuery`, `query`, `oracleReaderQuery`),
  the target's table and, when the Copy gives one, schema (without one the check file names the table alone), and the renames in `translator.mappings`. Activities of the types `ExecutePipeline` and `InvokePipeline` lead to the run in `output.pipelineRunId`, whose Copies count too. For each target, the last Copy that replaced the table and every Copy after it count; the last one gives the check, and when they read different sources the table is skipped. Checks are written for one lakehouse: the attached one, else the one with most tables.
- The connection in the check file is the entry of the settings file with that `fabric_connection` or `auth.fabric_connection`. Without one, the name is made from the Fabric connection's own name. If the folder has no settings file, write one with these connections;
  if it has one, leave it alone and let the report say which lines to add.
- An existing entry is used only when its database fits. A MySQL Copy from another database than the connection's is written as `database.table`. For PostgreSQL that `database` is written to the settings: a direct connection reads it, and a pipeline refuses it, so that a table of the same name in the connection's own database is never read instead.
- A source without a connection that has a SQL endpoint (a Fabric warehouse) gets a settings entry with `server` and `database`.
- Upsert keys are the keys. Else the primary key, and a cut-off suggestion, are read from the source as in `draft`, only for tables, and only for connections that can be signed in to; without them the file has no `keys`, and the report says so.
- A Copy that doesn't replace the table (`tableActionOption`, `writeMethod`, `writeBehavior`; default append) and whose query picks rows (WHERE, HAVING, TOP, LIMIT...) is an incremental load: the query holds only the last part. When it reads one table, the whole table is compared (with a column list: the query without its condition) and a comment says so; otherwise it is skipped. In a replacing load `SELECT * FROM t WHERE c` is written as table and filter.
- Not written, with the reason in the report: Copies into or out of files, targets outside a lakehouse, inputs hidden by `secureInput`, stored procedures, lakehouse sources, queries that aren't one SELECT or whose condition uses the current time. A Copy that wrote fewer rows than it read is reported too.
- Clear errors for: no such pipeline, no completed run, a run whose activities are no longer kept, no Copy in it, no access.

## 13. Tests

- `tests/unit`: no Spark, no network. `tests/spark` (marker `spark`): a Spark session, temp views only, no file writes, skipped without pyspark or Java.
  `tests/live` (marker `live`): real databases, each skipped unless its environment variable is set: `DQPARITY_TEST_SERVER`, `_DATABASE`, `_TOKEN` (or `_USER`, `_PASSWORD`) for SQL Server, `DQPARITY_TEST_WAREHOUSE`, and
  `DQPARITY_TEST_POSTGRES`, `_POSTGRES_OLD`, `_MYSQL`, `_MYSQL_OLD`, `_MYSQL_57`, `_MARIADB` as JSON with host, port, user, password and database.
- `tests/reference.py` calculates comparison texts and hashes in plain Python. Every dialect is compared with it, on real servers.
- Planted errors that must always be caught, on every database: a missing row, a duplicate, a missing row and a duplicate together (equal counts), a changed amount, cut-off text,
  lost special characters, a shifted time zone, a dropped column.
- No server names, workspace ids or people's names in the repository.

## 14. The table map (`mapping.py`)

The way to check many tables from a notebook without writing files:

```python
tables = dqparity.map_tables("Shop MySQL", "silver")
tables["customers"] = "gold.dim_customer"
dqparity.run(tables, report="Files/reports/shop.html")
tables.save("Files/dq/shop.yml")            # dqparity.run("Files/dq/shop.yml") does the same later

def map_tables(source=None, target=None, *, source_schema=None, target_connection=None, include="*", exclude=(), target_name="{table}",
               pipeline=None, workspace=None, settings=None, variables=None, spark=None) -> TableMap
def load_map(path, *, variables=None) -> TableMap
```

- `source` is a connection of the settings, or else the name of a Fabric connection, which then becomes the entry `{fabric_connection: <source>}`. With `source=None` and a `source_schema`, the source is a schema in the lakehouse (bronze against silver, or tables a notebook loaded).
- `settings` is a mapping or a settings file, kept as written (before `${name}` is replaced), because `save` writes it into the map file. A `Settings` object is refused with a clear message.
- `source_schema`: one name or a list. Without it: MySQL and MariaDB use the connection's own database; others list the schemas that hold tables (`Side.schemas(client)`, no system schemas), take the only one, and otherwise raise a ConfigError that names them and asks for `source_schema`.
- `target` is the schema of the Fabric tables: in the lakehouse, or in the warehouse or SQL database that `target_connection` names. Several schemas may be given as a list; a name found in more than one is not a match but a suggestion problem: "found in silver and gold".
- **Exact match:** the name that `target_name` gives (`{schema}`, `{table}`), ignoring case. It is used at once.
- **Suggestion:** for a source table without one, the only Fabric table left whose name is the same after dropping everything but letters and digits, one leading or trailing layer word (`dim fact stg staging raw bronze silver gold tbl t src`, the source schema, the connection's database) and a plural ending (`customers`/`customer`, `categories`/`category`). It is never checked before it is confirmed: a wrong pair would look like a broken load.
- Keys come from the primary key, columns from `Side.tables`; one connection and one query of each kind per schema, as in `draft`. No cut-off is switched on; a likely column is shown as a hint.
- `pipeline="<name>"` instead of `source` and `target` takes the pairs from the load pipeline's last run: call `draft_from_pipeline` on a temporary local folder, read its files back and turn `DraftReport.skipped` and its notes into the map's own. Don't change what `draft_from_pipeline` does.

**`TableMap`** holds one entry per source table: a check document (the words of a check file, section 4) and a state: `matched`, `set` (by the user), `suggested`, `unmatched`, `left out`.

- `tables[name]` finds an entry by its table name or `schema.table`, ignoring case; an ambiguous or unknown name is a ConfigError with the closest names. It returns the document as a dict that may be changed in place.
- The dict of a suggested or unmatched entry has no target; writing one into it counts as setting it.
- `tables[name] = "gold.dim_customer"` sets the target table. The names of Fabric tables are written as in a check file. A table that doesn't exist in a schema that was listed is refused at once; one in another schema is taken as given.
- `tables[name] = {...}` merges check-file settings: `{"target": {"table": ...}, "keys": [...], "columns": {"rename": {...}, "ignore": [...]}, "source": {"filter": ...}}`. A wrong word is refused at once, with the message a check file gives.
- `tables[name] = None` leaves a table out on purpose. `tables.accept()` confirms all suggestions, `tables.accept("a", "b")` some.
- A new source name with a mapping adds an entry (a query, or a table that wasn't listed). `len`, iteration over names, `in`.
- `print(tables)` and the notebook's HTML show source table, Fabric table, keys and state, unmatched first, then Fabric tables that no source table uses, then one line that says what to do next. Text and HTML escape and wrap like `report.py`.
- `save(path)` writes one YAML file; it creates the folder, replaces the file, and holds no more than this:

```yaml
# dqparity table map: Shop MySQL -> silver
settings: {connections: {Shop MySQL: {fabric_connection: Shop MySQL}}}     # any settings of dqparity.yml
source_connection: Shop MySQL        # left out when the source is the lakehouse
target_connection: wh                # left out when the target is the lakehouse
tables:
  - {name: customers, source: {connection: Shop MySQL, table: customers}, target: {table: gold.dim_customer}, keys: [customer_id]}
not_checked:
  - {source: audit_log, reason: no Fabric table, check: {...}}            # check: the entry, complete
  - {source: orders, reason: suggested, suggestion: silver.x, check: {...}}
  - {target: silver.calendar}
```

A target without a `connection`, however it was set, is on the map's `target_connection`. A source or target schema that holds no table is a ConfigError. Names from a copied database's catalog are one part each. BigQuery needs `source_schema`.

`run` refuses a check whose source and target are the same table on the same connection.

**In `run`:** `checks` may be a `TableMap`, or the path of a map file (a file whose only document has `tables`); its settings are used unless `settings` is given. All entries that are matched or set are checked. A map without any is a ConfigError. `RunResult.not_checked: list[NotChecked(table, side, reason, expected: bool)]` lists the rest; `expected` is True for tables left out on purpose and for Fabric tables no source table uses. A source table that is not checked and not expected makes `RunResult.status` at least WARN, because an ingestion that forgot a table is not a clean pass; it never raises CheckFailed by itself. Text, HTML, the report and `to_dict` show them. Results tables stay as they are; the run's status there is `RunResult.status`.

**Listing the tables of copied databases** (`connections/catalogs.py`): one query per Fabric connection type that returns `table_schema, table_name, key_column, key_position` for every table and view of one schema (keys by LEFT JOIN, NULL without one), and one for the schemas; both are read by copying the query's rows as `CopiedSide` does. Oracle (`all_tables`, `all_views`, `all_constraints`), Snowflake (`information_schema.tables`; no keys), Redshift (`information_schema`, `pg_` catalogs for keys), BigQuery (`<dataset>.INFORMATION_SCHEMA`), Db2 LUW (`syscat`), Teradata (`dbc.TablesV`, `dbc.IndicesV`), SAP HANA (`sys.tables`, `sys.views`, `sys.constraints`). Names are compared as the catalog spells them. Type without a catalog query: a ConfigError that says to use `pipeline=` or to add the tables by hand. None of these is tested on a real database, and the README says so.

## 15. The report page (`page.py`)

`run(..., report="Files/reports/shop.html")` and `RunResult.save(path)` write one self-contained HTML file: no scripts from elsewhere, no fonts or images to fetch, readable on light and dark screens, on a phone and printed.

- Only `.html` or `.htm`; anything else is a ConfigError that says so. `run` checks the ending and creates the folder before any query runs. The file is replaced on every run. It is written after the results are saved and before `CheckFailed` is raised; a page that can't be written is a warning, and is raised at the end like a failed save, unless a table failed.
- The logo: an equals sign whose lower line becomes a check mark. `docs/logo/logo.svg` is the same drawing; a test compares them.
- Top: a title (`<source connection> to Fabric`), a sentence with the outcome ("18 of 20 tables match. 1 differs, 1 wasn't checked."; only tables that pass count as matching), when, how long, notebook, package version, run id.
- A line per metric: what it checks, its worst result, and the number of tables with each result. The five totals are taken from their
  measures; a table that broke off before a check counts as an error there, and a metric that no column of a table has isn't counted.
- One row per table, failed first: status, source and Fabric table, rows on both sides, difference, the reason in one sentence. Opening a row shows
  each check with its message and time, schema problems, the rows that differ (as masked in the result), every column's totals (those that
  differ first, "source → Fabric"; hidden values as "same" or "differs by"), columns not compared and why.
- Then the tables that weren't checked, with the reason. Then what was compared, in words: which checks ran, filters, ignored columns, tolerances.
- A status is a word with a colour, never a colour alone. Numbers are right-aligned with thousands separators. Every value from outside is escaped. Two boxes, for the status and the name, are the only script, and the page is complete without it.
- Row counts come from the `row_count` measures; a table whose check broke off shows a dash, never 0.
- For the filters and ignored columns, `TableResult` holds `source_filter`, `target_filter` and `ignored`. Results tables don't store them.

## 16. Every other source

A source that dqparity has no SQL for is read into a temporary Delta table and checked there. `source:` in a check document takes exactly one of:

| Word | What it is | Read by |
|---|---|---|
| `table`, `query` | as before; the query is in the source's own language | the way section 10 picks |
| `copy` | the source part of a Copy activity, as Fabric wrote it | the copy pipeline, with this source |
| `power_query` | a Power Query M expression, with the `connection` it uses | `notebookutils.powerquery` |

**More connection types** (`pipeline._SOURCES`), always by copying. Query in the source's own language; `table` only where plain `SELECT * FROM name` is right:

| Fabric type | Source, query, dataset | `table` |
|---|---|---|
| AmazonRdsForOracle | AmazonRdsForOracleSource, oracleReaderQuery, AmazonRdsForOracleTable | yes, catalog as Oracle |
| SQL with a host ending in `.sql.azuresynapse.net` | SqlDWSource, sqlReaderQuery, AzureSqlDWTable | yes |
| GreenplumForPipeline, Vertica, InformixForPipeline, Presto, MicrosoftAccess, Cassandra | `<Name>Source`, query, `<Name>Table` (PrestoObject) | yes |
| AzureDataExplorer, Kusto | AzureDataExplorerSource, query (KQL), AzureDataExplorerTable | the name alone is the query |
| CosmosDB | CosmosDbSqlApiSource, query, CosmosDbSqlApiCollection with `collectionName` | `SELECT * FROM c` |
| Salesforce, SalesforceServiceCloud | SalesforceV2Source, SalesforceServiceCloudV2Source, query (SOQL) | no: SOQL has no `*`, so ask for a query |
| Dynamics365, DynamicsCrm | DynamicsSource, query (FetchXML), DynamicsEntity | no |

**`copy`: the source as it was loaded.** The activity run of a load pipeline holds the source part of every Copy with all expressions filled in. For a source that `draft_from_pipeline` can't turn into a table or query (files, REST, SAP, SharePoint, MongoDB and so on), `map_tables(pipeline=...)` and `draft_from_pipeline` write that part under `copy`, and the check runs the same copy again into its own temporary table, with the Copy's column mapping and staging. So any source that a Fabric pipeline can load can be checked, through the connection that loaded it.

- Only what the Copy's source needs is kept: `type`, its settings, `datasetSettings` with its connection or Fabric item, `translator`, `enableStaging`. A definition that holds a header, or a setting whose name suggests a secret (password, token, secret, key, authorization, signature), is not written; the table is listed with that reason.
- A load that replaces the table is matched. One that adds rows (append, upsert, or no table action given) is only `suggested`, with the reason "this load adds rows: confirm it if every run loads all of them", and `draft_from_pipeline` skips it with that reason.
- The names in the temporary table are those of the target when the Copy maps columns, so no `rename` is written then.
- `filter` works on the copied rows, in Spark SQL. Keys can't be read; without them the whole row is the key, and the map says "add them to see which columns of a row changed".

**`power_query`** serves the connectors that only dataflows can read. `power_query` is an M expression; `connection` is a settings entry with a `fabric_connection`, or missing for a query that needs none. The rows go to a temporary Delta table at once, so that they are read from the source only once, and `PQ Arrow Metadata` is dropped. Clear errors: no such module on this runtime, more than 230 seconds (180 through a gateway), an M error. Number and text types arrive wider than the source's, so they are `widened`, as for copies.

**From a notebook's own DataFrame:** `source: {table: <temporary view or lakehouse table>}` without a connection, as before.

All copied ways share one class that owns the temporary table (`copied.py`) and drops it on close.

As built:
- A `copy` is also refused when it would change something: a stored procedure, a SQL query setting, `deleteFilesAfterCompletion`, a request other than GET. Each distinct `copy` has a pipeline of its own, named after its hash. An `@` in its values is escaped, so that the pipeline doesn't read it as an expression.
- Cosmos DB takes `table` (the container) and `filter`, not `query`. KQL, SOQL and FetchXML take no `filter`.
- Runtime 1.3 has the Power Query module too; both runtimes are tested.
- Power Query gives a failed query back as a table whose only column is `PQ Arrow Metadata`, and an error in a single value as NULL. Every date arrives as a date-time, so a date in the target is a warning, not a failure; a `decimal(38,*)` says nothing about the source, so sizes are not compared for it.
- `TableResult.rows_skipped` says why rows weren't matched; the page, the text summary and the map show it.
- A map file keeps, under `check`, the complete entry of each table that isn't checked, and names its `source_connection` and `target_connection` at the top.
- A catalog name that the database would read in another case is written as a `query` with quoted names.

## 17. Transformations (`transform.py`)

A check with an `expect` group compares the target with what a transformation of the source should give, not with a copy of it.

```yaml
name: silver.customers
source: {table: bronze.customers}      # or query; always read by Spark, so without a connection
target: {table: silver.customers}      # may have a connection: a warehouse
keys: [customer_id]                    # columns of the target
expect:
  where: {test customers: "is_test = false"}     # text, list, or name: condition. All must hold
  keep_latest: [updated_at]                      # one row for each key, the highest first; NULL is the lowest
  where_latest: {deleted: "is_deleted = false"}  # on the rows that keep_latest left
  distinct: false
  columns: {full_name: "concat(first_name, last_name)"}   # target column: Spark SQL over the input's columns
```

- `config._expect` makes the `ExpectSpec`. It refuses functions that change on every run, a semicolon, `columns.rename`, a
  connection on the source, and `expect` in the settings' `defaults`.
- `ExpectedSide` is a `SparkSide` whose relation is a query over the pinned input, so all checks work on it unchanged. The
  query needs the target's columns, so the runner builds it after both sides are open.
- **Expected columns:** those in `expect.columns`, and the input's own whose name the target has too. A target column that is
  neither is named in `not_compared` and in the schema message, and so is an input column that nothing uses.
- **Rules:** every input row gets the number of the first rule that removed it (`dqparity_step`, 0 for a kept row). A
  condition that gives NULL removes the row, as a `WHERE` does. Equally new rows are ordered by a hash of the row, so that
  every query picks the same one. Keys are partitioned by their expressions, since they are named as in the target.
- **Accounting:** the rows of the input, those removed by each rule, and what is left. It is read only with `row_count` and
  without a cut-off. The numbers are in the message, `TableResult.rows_in` and `TableResult.removed`.
- **Why a row is wrong:** for the sampled keys, `rows` asks for the removed rows (`ExpectedSide.removed`). A target row equal
  to one of them, or an extra row whose key only has removed rows, is reported with the rule. An extra row whose key isn't
  in the input at all is reported as such.
- **Ties:** when rows differ and several newest rows of a key would give different results, the message says how many keys.
- `expect()` returns the words of a check file, `Transformations` maps target names to them, and `save` writes a check file.
- **Several inputs (`expect.union`, `expect.join`).** `ExpectedSide._base_sql` puts the sources under each other, by column
  name, with `dqparity_part` and the number of a source's own filter that a row breaks. `_joined_sql` always joins left and
  puts the matching row beside the input as one struct with the join's name, so a bare column name never becomes ambiguous.
  An inner join is that join and a rule that removes rows without a match. Both only change the input's query: the rules, the
  accounting and all checks work on it as before.
- **A join that finds several rows** fails the table even if both sides agree (`explain_joins`), unless `many` is set. That is
  looked at for every table with a join, also without `row_count`.
- **Summed tables (`expect.group_by`, `expect.totals`).** The groups are the keys, and values are shown unless `show_values`
  is false. When sampled groups differ, `_causes_of_totals` sums them again with one mistake at a time (a rule not applied, a
  source or the unmatched rows left out) and names the mistake that gives exactly the table's totals.
- **Tolerance.** `rows` reads up to 20,000 differing rows back and drops those whose numbers are close enough. Summed tables
  always allow 1e-9 of a float, since adding in another order changes its last digits.
- **Types.** An expression's type can be wider than its values, such as DECIMAL(28,2) for a sum, so for calculated columns
  only lost decimals are a schema problem.
- **Causes.** `rows` hands the sampled keys to `ExpectedSide.causes` and gets back a sentence for each row, or nothing.
- **Several checks in one run.** `run([load, steps])` loads each and joins the settings of the maps. `_link` compares the
  tables' names (the last two parts are enough) and sets `step`, `inputs` and `broken_inputs`: the first wrong tables upstream.
  A status never changes because of another table.
- In the page, a run of only transformations says "expected" for "source", and lists where the rows went.

## 18. Rules (`rulebook.py`)

- `config._rules` turns the `rules` group into `RuleSpec`s, those under `warn` with severity WARN. Each has its text (`name`),
  which is what results and reports show. `rules()` returns the words of a check file. The module isn't called `rules`,
  because importing it would replace the function `dqparity.rules`.
- **A table with rules only** has no `checks`, `TableSpec.compared` is false, its source is its target and `_read_from` gives
  nothing. `metrics` doesn't change it. In a run of several lists, `_with_rules` adds the rules to a table that the run
  compares anyway, when it is the same table.
- `RuleBook` writes its SQL with the target's dialect, and only uses what every engine knows, so a warehouse can have rules.
  Rules on single rows are counted in one query. When that query fails, each rule gets its own, so that one bad expression
  doesn't hide the others. `unique` and `refers_to` have a query each.
- **NULL** breaks only `not_null`. No condition is written as `x IS NULL` on a predicate, which T-SQL doesn't have: a `CASE`
  that neither the condition nor its opposite meets counts the rows for which a condition gives NULL.
- **Constants** are written in the column's own type, so that the column is never converted. A day as the upper limit of a
  date-time means before the next day. A clock reading for a column of moments is in the check's `time_zone`.
- **References** use `NOT EXISTS`. A text column against another type is compared as comparison text (section 6).
- `fresh` counts the rows between now minus the age and a day from now, by the target's clock. When there are none, a second
  query reads how old the newest is.
- The rules look at the whole table, whatever the cut-off. The first measure of the check is the number of rows, and each other
  one is a rule: `metric` is its kind, `target_value` the rows that break it and `message` its text. Sampled rows are
  mismatches of the kind `breaks_rule`, with the rule as the reason.
- A broken rule alone doesn't cause a second check.

## 19. History tables (`history.py`)

- `expect.history` makes a `HistorySpec`. The target must be a Spark table and `keys` are required.
- The runner adds the condition for the current row to the target's filter, so all comparisons see the current rows only. The
  columns for the period and the flag aren't reported as unknown, since the `history` check looks at them; an
  expression under `expect.columns` compares them as well.
- `History.check` reads the whole table once: windows over the versions of each key give the start of the next version, the
  number of current ones and whether the compared columns are the same as in the version before. Every problem is a
  condition on that, counted together and sampled apart.
- Ends and starts are compared as moments when either column holds moments, and as clock readings otherwise.
- When every version leaves the same gap, the table ends its periods just before the next one, and the message suggests `step`.
- Results have the same form as those of rules. A version without a change is a warning, since the data is still right.
