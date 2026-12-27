# dqparity

Data quality validation for data engineers: dqparity proves that the tables you loaded match the source they came from, and
that the tables you made from them hold what you meant. It also checks rules on the data itself, such as unique keys and
allowed values, and tables that keep history. It compares columns, row counts, duplicates, column totals and the
rows themselves, says what differs and why, writes a report, keeps the results in Delta tables, and can stop a pipeline when
something is wrong.

```
pip install dqparity
```

It runs in a Microsoft Fabric or Databricks notebook. It reads SQL Server, Azure SQL, a SQL database in Fabric, a Fabric
warehouse, PostgreSQL, MySQL and MariaDB itself. On Fabric it can also use the connection that already loads your data, and
so reach a server behind a gateway, or a source it can't query itself. Only `SELECT` runs against your tables.

This is a beta. [What has been tested](#what-has-been-tested) says which platforms and databases were tried, and which weren't:
gateways and databases such as Oracle and Snowflake are still to come, and so are Databricks clusters and SQL warehouses.

## Start on Fabric

You need a notebook with a default lakehouse, the Contributor role in the workspace, and access to the Fabric connection that
loads your data. [Install](#install) the package. Name that connection and the lakehouse schema it loads into:

```python
import dqparity

tables = dqparity.map_tables("Shop MySQL", "silver")
tables                                   # shows each source table, its Fabric table, keys and state
```

A table of the same name is matched at once. A name that only looks alike (`customers` and `dim_customer`) is
suggested, and is not checked until you confirm it. Correct the rest, then run:

```python
tables["suppliers"] = "gold.dim_vendor"              # the Fabric table of a source table
tables["orders"] = {"keys": ["order_id"], "columns": {"ignore": ["etl_loaded_at"]}}   # any settings of a check file
tables["audit_log"] = None                           # leave a table out on purpose
tables.accept()                                      # confirm every suggestion, or accept("products")
tables.save("Files/dq/shop.yml")                     # later: dqparity.run("Files/dq/shop.yml")
dqparity.run(tables, report="Files/reports/shop.html")   # raises CheckFailed when a table fails, after saving the report
```

A source table that was neither checked nor left out makes the run a warning, so a load that forgot a table is not a
clean pass. No cut-off is set; the list only names a column that could serve as one. A schema that holds no table is an
error, and so is a table compared with itself. The rows of a table without keys are compared too, but a
changed row then shows as one missing and one extra; add keys to see which columns changed. A saved map is a snapshot: when tables were added since, map again
or set their Fabric table.

- **Which schema.** MySQL and MariaDB use the connection's database. Elsewhere give `source_schema=` when the database
  has more than one schema.
- **Names.** `target_name="{schema}_{table}"` says how the load names tables. `include=` and `exclude=` pick tables.
- **Other targets.** `target_connection=` names a warehouse or SQL database from `settings=`. Without a source
  connection, `source_schema=` is a lakehouse schema: `map_tables(None, "silver", source_schema="bronze")`.
- **From the pipeline.** `map_tables(pipeline="Load sales")` takes the pairs from the load pipeline's latest run.
- **Databases dqparity can only copy.** Oracle, Snowflake, Redshift, BigQuery, Db2, Teradata and SAP HANA are listed by
  a query of their catalog. None of these queries has been run on the real database. Each query is copied, so listing
  takes a pipeline run.

## Check a transformation

Check the load first, source against bronze. Then say what each silver table should hold, and dqparity works it out from
the bronze table and compares it with the table that your notebook wrote. This is the same on Fabric and Databricks:

```python
steps = dqparity.transformations()
steps["silver.customers"] = dqparity.expect(
    "bronze.customers",
    where={"test customers": "is_test = false"},          # the rows that stay, each filter under a name of its own
    keys="customer_id",
    keep_latest="updated_at",                             # one row for each key: the newest
    where_latest={"deleted customers": "is_deleted = false"},   # which of those stay
    columns={
        "customer_id": "id",                              # renamed
        "full_name": "concat_ws(' ', first_name, last_name)",   # calculated
        "amount": "CAST(amount AS DECIMAL(10,2))",        # converted
    },
    ignore="loaded_at",                                   # not compared
)
dqparity.run(steps, report="Files/reports/silver.html")
```

Every metric works as it does for a load, and the report also accounts for the rows: how many the input has, how many each
rule removed, how many should be left and how many there are. A row that shouldn't be there is traced to the rule that
should have removed it, such as a forgotten filter or an older version that was kept.

- **Order.** `where` first, then `keep_latest`, then `where_latest`, then `columns`, then `distinct=True`, which leaves out
  repeated rows. Filter deleted rows in `where_latest`: in `where`, the version before the deletion would come back.
- **Expressions** are Spark SQL over the input's columns. One that changes on every run, such as `current_timestamp()`, is
  refused: put that column in `ignore`.
- **Other columns** are expected as they are when both tables have them. A column of the silver table that is neither in the
  input nor in `columns` can't be checked, and the report names it.
- **Write the rule, not the code.** If you paste the SQL of the notebook, a mistake in it passes here too.
- **Anything else**, such as window functions or pivots, can be given as `dqparity.expect(query="SELECT ...")`. Rows that
  the query itself drops are then not accounted for.
- **New rows in bronze.** Run the check right after the transformation. Rows that arrived since are reported as missing,
  unless `where` or a cut-off leaves them out.
- **Equally new rows.** When two rows of a key share the highest `keep_latest` value, either could be right. If the table
  then differs, the message says so; add a second column, `keep_latest=["updated_at", "id"]`.
- **Files.** `steps.save("Files/dq/silver.yml")` writes a check file with an `expect` group, and `dqparity.run` reads it.

### Tables made from several

```python
steps["silver.customers"] = dqparity.expect(
    union={                                               # or a list of tables, when their columns are alike
        "erp": {"table": "bronze.erp_customers", "columns": {"customer_id": "kunde_nr"}},
        "crm": {"table": "bronze.crm_customers", "where": {"test customers": "NOT is_test"}},
    },
    keys="customer_id",
    keep_latest="updated_at",                             # the newest of both sources
)
steps["silver.orders"] = dqparity.expect(
    "bronze.orders",
    join={"c": {"table": "silver.customers", "on": "customer_id"}},   # or a condition: "buyer = c.customer_id"
    keys="order_id",
    columns={"customer_name": "c.full_name"},
)
steps["gold.sales_by_month"] = dqparity.expect(
    "silver.orders",
    where={"cancelled orders": "NOT is_cancelled"},
    group_by={"month": "date_trunc('month', ordered_on)"},
    totals={"revenue": "sum(amount)", "orders": "count(*)"},
)
```

- **Union.** The report counts the rows of each source. A source that was left out or loaded twice is named. `columns` and
  `where` inside a source are for that source only; a column that one of them doesn't have is expected to be NULL there.
- **Join.** Every expression can use the joined table's columns under the short name, such as `c.full_name`; a name on its
  own always means the main table's column. Rows without a match stay, with NULL, and are counted; `"how": "inner"` removes
  them. When the join finds several rows for one, the check fails, because that repeats rows and doubles totals. If you mean
  it, add `"many": True`. `where` inside a join chooses which of its rows are used.
- **Summed tables.** Every group is compared. The report names missing and extra groups, shows both totals, and says when a
  total is wrong because removed rows were counted, or because a join or a missing source left rows out. `tolerance=0.01` or
  `tolerance="0.1%"` allows small differences. Clean the rows in an earlier table: `columns`, `keep_latest` and `distinct`
  can't be used together with `totals`.

### Tables that keep history

A history table (SCD type 2) holds every version of a row, with the period in which it was valid:

```python
steps["gold.dim_customer"] = dqparity.expect(
    "silver.customers",
    keys="customer_id",
    history={"from": "valid_from", "to": "valid_to", "current": "is_current"},
)
```

The current rows are compared with the input, as for any other table. A changed customer without a new version, or a deleted
one that is still current, is reported as a row that differs. A second check, `history`, looks at every version:

| What must hold | A usual cause when it doesn't |
|---|---|
| A key has at most one current row | the old version wasn't closed |
| Every version has a start, and none ends before it starts | wrong dates in the load |
| The versions of a key don't overlap and leave no gap | a version was closed with the wrong date |
| A version is current exactly when its end is open | the flag and the date were set by different steps |
| A new version differs from the one before (a warning) | the load compares a column that always changes |

- **No end** is NULL or a date from the year 9999 on. If your table writes another date, add `"end": "2999-12-31"`.
- **Ends just before the next start.** By default a version ends at the moment the next one starts. If yours ends a day or a
  millisecond earlier, add `"step": "1d"` or `"step": "1ms"`. The message suggests the right one.
- **Keys that come back.** A customer who was deleted and returned leaves a gap. Add `"gaps": "ignore"`, or `"warn"`.
- **The current row** is marked by a column that is true or 1. For anything else give a condition, such as
  `"current": "status = 'A'"`. Without `current`, the version without an end is the current one.
- **The input holds every key.** A key that is missing from it counts as deleted. If your input only holds the changes of a
  day, compare with a table that has all keys.
- To check the start of the current version too, say where it comes from: `columns={"valid_from": "updated_at"}`.
- The table must be in the lakehouse or catalog, not in a warehouse.

### From the source to the last table

```python
load = dqparity.map_tables("Shop MySQL", "bronze")
dqparity.run([load, steps], report="Files/reports/shop.html")
```

One run checks the load and every transformation, and the report shows them step by step. If a table is wrong, everything
made from it says so and names the first wrong table, so that you start there. A table that matches its input also says so
when that input is wrong: the transformation did its work, on wrong data.

## Rules for the data

A table can match its source and still hold bad data. Rules say what must be true for its rows, whatever it is made from:

```python
steps["gold.sales"] = dqparity.rules(
    unique="sale_id",                                     # or ["order_id", "line"] for columns that are unique together
    not_null=["customer_id", "amount"],
    allowed={"status": ["paid", "open", "cancelled"]},
    between={"amount": [0, 100000], "ordered_on": ["2020-01-01", None]},   # None: no limit on this side
    refers_to={"customer_id": "gold.dim_customer.customer_id"},            # the value must be there
    conditions={"ships after the order": "shipped_on >= ordered_on"},      # any SQL condition, under a name of your own
    fresh={"loaded_at": "1d"},                            # the newest value is at most a day old
    warn=dqparity.rules(not_null="email"),                # rules that only give a warning
)
dqparity.run([load, steps], report="Files/reports/shop.html")
```

The report lists every rule, how many rows break it, and a sample of them by key. The sample names rows by `keys=`, or else by
the columns of a `unique` rule. Values are masked, as everywhere, unless you add `show_values=True`.

- **Empty values** only break `not_null`. The other rules pass over them, and a condition that gives NULL for a row doesn't
  break its rule either; the report says for how many rows that was so. Repeated NULLs don't break `unique`.
- **An empty table** gives a warning, because its rules had nothing to look at.
- **Together with a comparison.** `dqparity.expect(..., rules=dqparity.rules(...))` checks both. Rules for a table that the
  same run loads, such as `steps["bronze.orders"]`, are added to that table's checks.
- **Some rows of the other table.** `refers_to={"customer_id": {"table": "gold.dim_customer", "column": "customer_id",
  "where": "is_current"}}` looks at these only.
- **Dates.** An upper limit without a time, such as `"2026-01-31"`, includes that whole day. `fresh` takes `30m`, `12h` or
  `2d`, and passes over dates more than a day in the future.
- **A warehouse or database table** can have rules too: `dqparity.rules(..., target={"connection": "warehouse", "table":
  "dbo.sales"})`. Its conditions are then in that database's own SQL.
- **Several unique keys:** `unique=[["sale_id"], ["order_id", "line"]]`.
- `metrics=` chooses what is compared. Rules are always checked.

In a check file the same words stand under `rules`:

```yaml
name: gold.sales
target: {table: gold.sales}
rules:
  unique: sale_id
  not_null: [customer_id, amount]
  allowed: {status: [paid, open, cancelled]}
  between: {amount: [0, 100000]}
  warn:
    conditions: {ships after the order: "shipped_on >= ordered_on"}
```

## The report

`run(..., report="Files/reports/shop.html")`, or `result.save(path)`, writes one HTML file that needs nothing else: it
can be opened, mailed or printed, on light and dark screens. It shows:

- the outcome in a sentence and a bar, with the rows in the source and in Fabric
- each metric: what it checks, and how many tables passed, failed or couldn't be checked
- each table, failed ones first. Opening one shows every check on it, columns with a schema problem, a sample of the rows
  that differ with the likely reason, and the totals of every column side by side
- the tables that were not checked, and what the comparison left out (metrics not chosen, filters, ignored columns, tolerances)

 Values of differing rows are masked as in the results; table names and column names are shown.

## What it checks

| Check | What it compares | Finds |
|---|---|---|
| `schema` | columns and types | missing columns, types too small for the source |
| `row_count` | number of rows | missing or extra rows |
| `duplicates` | rows with the same key, or the same whole row in a table without keys | rows that the load repeated |
| `totals` | sum, minimum, maximum, NULLs and text length of every column | changed values, without reading rows back |
| `rows` | every row, by hash | exactly which rows are missing, extra, duplicated or changed, and in which columns |

All of them run unless you choose. `metrics=` names what to validate:

```python
dqparity.run(tables, metrics=["row_count", "duplicates"])     # only these
dqparity.run(tables, metrics="full")                          # everything
```

The metrics are `schema`, `row_count`, `duplicates`, `nulls`, `sum`, `min`, `max`, `text_length` and `rows`; `totals` stands for the
five in the middle. `row_count` counts the rows, `rows` compares each of them. A check file can choose too, with `checks:`
(see [Check files](#check-files)); `metrics=` then wins, and keeps the tolerances, columns and severity that the file sets. The
report names the metrics that were left out, because a run with few metrics proves less.

`duplicates` compares both sides: it fails when Fabric repeats more rows than the source, or others. A source that has
repeated rows itself passes when Fabric has the same ones, and the message says how many. NULL counts as a value here.

`rows` is what makes the comparison exact. A missing row and a duplicate can cancel out in a count, and two wrong amounts
can cancel out in a total. Both databases calculate the hashes themselves, so the data stays where it is: only checksums
travel, and then the few rows that differ. (A database dqparity can't query itself is different: its rows are copied to
the lakehouse first, see [Other databases](#other-databases).)

Three million rows of 14 columns take about 30 seconds with every metric when everything matches, and about 10 with only
`row_count` and `duplicates`. That is with a SQL database in Fabric as the source, and Runtime 2.0 with 8 cores. The first run
after a pause, or beside other work on the same database, can take a few times longer.

## Install

**Fabric.** Open or create an environment, add `dqparity` from PyPI as an external library, publish, and attach the
environment to your notebook. This also works in pipelines. For a quick try, run `%pip install dqparity` in the notebook.
Fabric turns `%pip` off in pipeline runs, so use an environment there. A workspace that blocks public repositories needs the
wheel file instead, uploaded to the environment as a custom library.

**Databricks.** Run `%pip install dqparity` in the notebook. For jobs, add it as a PyPI library of the task.

It needs Python 3.11 or later and Spark 3.5 or later, which means Fabric Runtime 1.3 or 2.0, Databricks Runtime 15.4 LTS or
later, or Databricks serverless compute with environment version 2 or later. Some databases need a driver as well, listed
under [Databases](#databases).

## A check without files

Settings and checks can also be dicts. This works with a server's name instead of a Fabric connection:

```python
import dqparity

settings = {
    "connections": {"erp": {"server": "erp-sql.database.windows.net", "database": "erp"}},
}
check = {
    "name": "orders",
    "source": {"connection": "erp", "table": "sales.orders"},
    "target": {"table": "silver.orders"},
    "keys": ["order_id"],
}
result = dqparity.run(check, settings, raise_on_fail=False)
```

On Fabric this signs in to SQL as you, so there is no password to store. This is what it prints for a table with two
missing rows and one changed amount:

```text
FAIL   orders  200,000 rows  6.4 s (checked again)
dqparity 0.4.0 | 2026-12-27 07:31:43 UTC | 1 table, 1 failed

FAIL   orders  200,000 rows  6.4 s (checked again)
  erp: sales.orders -> silver.orders
  schema      pass   No schema problems in 14 compared columns
  row_count   fail   Target has 2 fewer rows than source (199,998 of 200,000)
  duplicates  pass   No repeated rows, by order_id
  totals      fail   is_gift: sum differs by 2; weight_kg: sum differs by 77,753.3; customer_note: total
                     length differs by 33; order_id: sum differs by 233,260; tax: sum differs by 603.8060 and
                     5 more
  rows        fail   3 rows differ: 2 missing in target, 1 changed (amount). amount: the 1 sampled row is 0.50
                     higher in target
  rows that differ:
    missing in target  order_id=180443
    missing in target  order_id=52817
    changed  order_id=4242  amount: 0.50 higher in target
```

## Start with check files

A check file per table is the better way when checks are reviewed or kept in Git, or when tables need settings of their own.
Name the pipeline that loads the data; it must have run at least once:

```python
import dqparity

dqparity.draft_from_pipeline("Load sales", "Files/checks")   # the name of the pipeline that loads the data
```

This reads what the pipeline's latest completed run really copied, and writes one check file for every table it copied into
a lakehouse, plus a settings file that names the connections. It prints what it wrote, what it left out and why. Look
through the files, then:

```python
dqparity.run("Files/checks")
```

A table that differs is described, and the call raises `CheckFailed`.

### No pipeline to learn from

Name the Fabric connection in a settings file, `Files/checks/dqparity.yml`:

```yaml
# dqparity.yml
connections:
  shop:
    fabric_connection: Shop MySQL        # its name or ID, or the ID from the Connections pane. It gives the server, database and sign-in
```

and write a check file next to it, `Files/checks/orders.yml`:

```yaml
# orders.yml
source: {connection: shop, table: shop.orders}
target: {table: silver.orders}
keys: [order_id]                         # what identifies a row
```

Then `dqparity.run("Files/checks")`. To have the check files written for a whole schema, see
[Check a whole schema](#check-a-whole-schema).

## Check a whole schema

Keep settings and checks in files, so they can be reviewed and run on a schedule. Put `dqparity.yml` in a folder:

```yaml
# dqparity.yml
connections:
  erp:
    server: erp-sql.database.windows.net     # or fabric_connection: <name>
    database: erp
results:
  schema: dq               # results go to dq.dqparity_runs, dq.dqparity_checks and so on
defaults:                  # used by every check file that doesn't say otherwise
  cutoff: {lag: 15m}
```

Then let dqparity write a check file for every source table that has a table of the same name in the lakehouse:

```python
dqparity.draft("erp", source_schema="sales", target_schema="sales", folder="Files/dq/checks")
```

It takes the keys from the primary keys, suggests a cut-off column where it finds one (as a comment, for you to switch on),
and lists the tables it couldn't match. Existing files are left alone. If your lakehouse adds a prefix or suffix, pass
`target_name="{schema}_{table}"`. It can't list the tables of a database that has to be copied; use `draft_from_pipeline`
for those.

Run them all:

```python
dqparity.run("Files/dq/checks")
```

### From a load pipeline

`draft_from_pipeline(pipeline, folder)` takes the pipeline's name or ID, and `workspace=` with the workspace's ID when
it is in another workspace than the notebook. Attach the lakehouse that the pipeline loads; tables of a second lakehouse
are left out. It reads the latest completed run, or the one you name with `run=`, including pipelines that it calls. It
takes each Copy's connection, table or query, target, renamed columns and upsert keys, and leaves out columns that the
Copy doesn't load. Other keys are read from the source where dqparity can sign in to it; otherwise the file has none,
and the report says so. Existing check files are kept unless you pass `overwrite=True`.

Some Copies get no check file, with the reason in the report: copies into or out of files, targets outside a lakehouse,
and inputs hidden by secure input. For an incremental load (an append or upsert with a `WHERE` in its query) the query
holds only the last part. If it reads one table, the check compares that whole table and a comment says so; otherwise it
is skipped. Such a check also shows rows that the load added twice, or never removed after they were deleted in the
source.

If the folder already has a settings file, it is left alone and the report says which lines to add. In the one it writes,
`results` is commented out; remove the `#` to keep the results.

## Stop a pipeline

`run` raises `CheckFailed` when a table fails, which fails the notebook, and with it the Fabric pipeline or Databricks job.
Put the notebook after the load and before anything that uses the data. Results are saved before it stops.

- `on_fail: continue` in a check file lets that table fail without stopping.
- `severity: warn` on a check reports the difference as a warning.
- `raise_on_fail=False` doesn't stop for a failed table, and returns the result: `result.passed`, `result.show()`, `result.to_dict()`.

A table that fails is checked once more after 10 seconds, in case it was being loaded at that moment. (Not when only its
schema is wrong or a rule is broken, since that doesn't pass by itself.)

## Check files

In a file, only `source` and `target` are required. A check given as a dict also needs `name`. One file can hold several checks
separated by `---`.

```yaml
name: orders                       # default: the file name
source:
  connection: erp
  table: sales.orders              # or query: a SELECT in the source's own SQL
  filter: "region_id = 4"          # optional, in the source's own SQL
target: {table: sales.orders}      # add connection: for a warehouse
keys: [order_id]                   # what identifies a row. Needed to say which columns changed
cutoff: {column: updated_at, lag: 15m}
time_zone: UTC                     # see "Dates and time zones"
columns:
  rename: {cust_no: customer_id}   # source: target
  ignore: [etl_loaded_at]
checks:                            # default: all of them
  - schema
  - row_count: {tolerance: 0.5%}   # a number or a percentage
  - totals: {columns: [amount, tax], tolerance: 0.01, severity: warn}
  - duplicates                     # or duplicates: {columns: [email]} for columns other than the keys
  - rows: {sample: 50}             # how many differing rows to list
on_fail: stop                      # or continue
recheck: true                      # or false, or a wait such as 30s
show_values: false                 # see "What is stored"
show_keys: true
```

`${name}` anywhere in a file is replaced from `dqparity.run(..., variables={"name": "value"})`, for example to use one set
of files for test and production. A misspelt setting is an error that names the file and suggests the right word.

Other check settings: `totals` takes `metrics`, a list of `nulls`, `sum`, `min`, `max` and `text_length`. `schema` takes `types` and `extra_columns` (each `fail`, `warn` or `ignore`). `rows` takes `tolerance`
(rows or a percentage), `columns` and `max_rows` (how many row hashes to read per side when a lot differs, 200,000 by default).

### Rows that change during the check

A source that is in use is always ahead of the lakehouse. `cutoff` leaves out rows changed in the last few minutes, on both
sides, by the source's own clock. Use a column that is set on every change, and a lag longer than the time between loads.
Instead of `lag`, `at` takes a fixed date and time, or a number for a column that counts up. A column that holds its dates as
text works too.

If the column has no time zone and its values aren't in the server's own zone, set `time_zone`. Azure SQL's clock, for example,
always runs in UTC, whatever zone your application writes.

With keys, dqparity also recognises a row whose old version is still in the lakehouse because it changed after the
cut-off, and doesn't report it as a difference.

### Dates and time zones

A column such as SQL Server's `datetime2`, PostgreSQL's `timestamp` or MySQL's `datetime` has no time zone, while Spark's
`TIMESTAMP` is a moment in time. `time_zone` says which zone the source's values are in. The default, UTC, is right when the
load didn't convert anything. A wrong zone shows up as "all 100 sampled rows shifted by +05:30". Columns that hold moments
(`datetimeoffset`, `timestamptz`, MySQL's `timestamp`) are compared as moments.

### How values are compared

Values are compared by what they mean, not how they are stored: `decimal(18,2)` 1.50 equals `decimal(38,6)` 1.500000, and a
number stored as text equals the number, although `schema` warns about it. Text is compared exactly, including letter case and
accents; trailing spaces are ignored only for `char` and `nchar`. Date-times are compared to the microsecond, floats bit by
bit. MySQL's and MariaDB's `FLOAT` is the exception: those servers give out only its first 6 digits, to every program, so
that is what is compared. In the same way, a `DOUBLE(10,5)` is compared with the 5 decimals that they give out. In `totals`,
float columns are allowed a relative difference of 0.000000001, because adding floats in another order gives a slightly
different sum. NULL and empty text are different.

SQL Server's `geography`, `geometry`, `hierarchyid`, `sql_variant` and `json`, spatial types, and arrays, maps and structs
aren't compared. `schema` warns about
them and the results list them; add them to `ignore` to accept that.

### Good to know

- Spark 3.5 loads SQL Server's `datetimeoffset` as text and drops the fractions of a second from `time` columns. The first is
  fine: text with an offset is compared as a moment. The second is a real loss, and `rows` reports it.
- With `time_zone` set, two moments exactly an hour apart look the same when both fall in the hour that repeats as clocks go
  back.
- Fabric's native engine on Runtime 1.3 can't convert dates after 2037 to a time zone with clock changes. The check then
  ends as an error, never as a pass. Turn the engine off for the session with
  `spark.conf.set("spark.native.enabled", "false")`.
- In a database with a compatibility level below 130, a `float` with more than 15 digits, or more than 17 decimals, can differ
  in the last digits from the decimal it was loaded into.
- A `query` on a warehouse returns `uniqueidentifier` as if it were text. Make it a view, and name that as the `table`.
- A table that Databricks Lakeflow Connect keeps with history (SCD type 2) also holds old versions of rows. Give the target
  `filter: "__END_AT IS NULL"`. Its versions can be checked as well: see [Tables that keep history](#tables-that-keep-history).
- SQL Server can't read memory-optimized tables in a snapshot, so over ODBC their check ends as an error. Give them a
  connection with `driver: jdbc`.

## Databases

In all cases the sign-in needs `SELECT` on the tables it compares, and nothing that writes.

| Database | Install | Smallest settings |
|---|---|---|
| SQL Server 2016 or later, Azure SQL, SQL database in Fabric, Fabric warehouse | nothing on Fabric | `server`, `database` |
| PostgreSQL 12 or later, with a UTF-8 database | `psycopg[binary]` | `type: postgres`, `server`, `database`, `auth` |
| MySQL 5.7 or later, MariaDB 10.6 or later | `pymysql` | `type: mysql`, `server`, `database`, `auth` |
| Any of these, through a Fabric connection | nothing | `fabric_connection` |

To install a driver, add it to the environment, or run `%pip install "psycopg[binary]"` or `%pip install pymysql`. Without
it, a `fabric_connection` is read through a pipeline instead; with `server`, you get an error that says what to install.

```yaml
# dqparity.yml
connections:
  erp:
    server: erp-sql.database.windows.net   # host, host\instance or host,port. Signs in as you
    database: erp
  crm:
    type: postgres
    server: crm.example.com                # or host:port
    database: crm
    auth: {user: reader, password: {key_vault: "https://my-vault.vault.azure.net/", secret: crm-reader}}
  shop:
    type: mysql                            # also for MariaDB
    server: shop.example.com
    database: shop
    auth: {user: reader, password: {env: SHOP_PASSWORD}}
```

On PostgreSQL the user also needs `CONNECT` on the database and `USAGE` on the tables' schema.

**How types are compared** follows [How values are compared](#how-values-are-compared), with these differences:

- PostgreSQL: a `numeric` without a precision is compared to 6 decimals, or to those of the lakehouse column when it has
  more. `json`, `jsonb`, enums, `xml` and network addresses are compared as text. Ranges, `interval`, `timetz`, bit strings
  and geometric types aren't compared. `NaN` and infinity in a `numeric` or a date are reported, not treated as NULL.
- MySQL and MariaDB: `tinyint(1)` may be a boolean in the lakehouse. `json`, `enum` and `set` are compared as text. A zero
  date such as `0000-00-00` is reported as a difference, not treated as NULL. A row longer than the server's
  `max_allowed_packet` can't be hashed and ends as an error.
- SQL Server 2019 or later, Azure SQL or a warehouse is needed when the other side of a check is PostgreSQL, because both
  sides must then hash text as UTF-8.

## Other databases

Everything dqparity has no SQL for is loaded into a temporary Delta table in the default lakehouse, checked there and
dropped. Nothing to install. A check says what to load in one of three ways.

**A Fabric connection.** `source: {connection: c, table: t}` (or `query:`, in the source's own language) copies the rows
through the connection. That works for Oracle and Amazon RDS for Oracle, Snowflake, Amazon Redshift, Google BigQuery, Db2,
Teradata, SAP HANA, Azure Synapse, Greenplum, Vertica, Informix, Presto, Microsoft Access, Cassandra, Azure Data Explorer
(`table` is the name; `query` is KQL), Cosmos DB (`table` is the container), and Salesforce and Dynamics (`query` only:
SOQL or FetchXML). **None of these has been tested on the real system.**

**`copy`: the source as it was loaded.** For files, REST, SharePoint, MongoDB and other sources of a load pipeline,
`map_tables(pipeline=...)` and `draft_from_pipeline` write the source part of the Copy activity, and every check runs that
copy again with the same connection and column mapping:

```yaml
name: orders
source:
  copy: {source: {type: DelimitedTextSource, storeSettings: {...}, datasetSettings: {...}}, translator: {...}}
  filter: "amount > 0"            # optional, in Spark SQL, on the copied rows
target: {table: silver.orders}
keys: [order_id]                  # add them to see which columns changed
```

- A load that replaces its table is matched. One that adds rows is only suggested: accept it if every run loads all rows.
- A source that holds a header, a password, a key, a token or a signed address isn't written to a file, and neither is one
  that would change something (a stored procedure, deleting files after copying, a request other than GET).
- Without keys, a changed row shows as one missing and one extra.
- Tested with CSV, JSON and Parquet files in a lakehouse, CSV over HTTP and OData. Other connectors use the same mechanism but weren't tested.

**`power_query`** reads what only dataflows can, in a Fabric notebook (Runtime 1.3 or 2.0):

```yaml
name: orders
source:
  power_query: |
    let Source = #table(type table [id = Int64.Type, name = text], {{1, "a"}}) in Source
target: {table: silver.orders}
keys: [id]
```

When the expression uses a connection, add `connection:` with the name of a `fabric_connection` entry of the settings.
A query may take at most 230 seconds (180 through a gateway). Power Query turns an error in a single value into NULL.
Number and text types come wider than the source's, and every date arrives as a date-time, so a date column in the target
gives a warning. Tested without a connection only.

**A DataFrame of your own:** register it as a temporary view (or save it) and use `source: {table: name}` without a
connection.

A copy proves that your table holds what a fresh copy through the same connection gives. It **can't** notice what the copy
itself changes, such as rounded numbers or cut text, because the load made the same change. Every run loads all the rows.
The cut-off uses Spark's clock in UTC, so for a source in another time zone use `cutoff: {column: ..., at: ...}`.

## Fabric connections

With `fabric_connection` you don't choose how the database is reached. dqparity looks the connection up, tries the fastest
way, and says in the output when it takes another one.

| The connection | How it is read |
|---|---|
| SQL Server, PostgreSQL, MySQL or MariaDB, and the notebook can connect | **direct**: the notebook queries the database |
| the same, through a gateway | **pipeline**: a Fabric pipeline runs each query through the connection |
| the same, when the notebook can't connect (no driver, sign-in not readable, server not reachable) | **pipeline** |
| any other database | **copy**, see [Other databases](#other-databases) |

If the server refuses the sign-in, no other way is tried, so that a wrong password isn't sent twice. To choose yourself, set
`driver: pipeline` or `driver: copy`, or a driver (`odbc`, `jdbc`, `psycopg`, `pymysql`) for a direct connection only. For a
small table behind a gateway, `driver: copy` is faster than a pipeline (in a test with 200,000 rows, 1 minute instead of 2),
but it can't notice what the copy itself changes, as described above.

What must be allowed:

- Everywhere: your access to the connection.
- Direct: the connection must be added to the notebook, and named by the ID that this notebook has for it. Open the notebook's
  Connections pane, find it under Global permissions and connect it. Then choose Copy ID in its menu, and use that ID as
  `fabric_connection`. With the connection's name or usual ID, Fabric doesn't give a notebook the sign-in, and the pipeline is
  used. The ID differs in every notebook, and changes when you connect again. The connection is listed there only when it was
  created with the setting that lets notebooks use it ("Allow Code-First Artifacts like Notebooks to access this
  connection"), which can't be changed afterwards. It also needs a stored user name and password, key or service principal:
  a notebook can't read an OAuth 2.0 sign-in. When any of this is missing, the pipeline is used.
- Pipeline and copy: the Contributor role in the notebook's workspace, and a default lakehouse.

### What a pipeline costs and leaves behind

- A step takes about half a minute. Tables are checked ten at a time and their queries share a step, so a step costs no more
  for ten tables than for one. In a test, tables that match took about 2 minutes and tables that differ about 3; 37 tables
  took 11 minutes together.
- Every query is billed as a Copy activity, about 360 capacity unit seconds.
- There is one pipeline item for each connection, named `dqparity_query_...` (`dqparity_copy_...` when copying), in the
  notebook's workspace. Delete it when you stop using dqparity.
- Query answers are written under `Files/dqparity/` in the default lakehouse and deleted once read. They hold column lists,
  totals (which include smallest and largest values), hashes and, for a few differing rows, their values. A run that is
  interrupted can leave files behind.
- Fabric's run history shows the queries, as it does for any pipeline.
- Queries run one by one on separate connections, so they don't see one frozen moment. Use a `cutoff` for a source in use.
- A `query:` in a check file doesn't work this way on PostgreSQL and MySQL. Make it a view, or use `table` with `filter`.

## Servers and sign-in

With `server`, the sign-in is set by `auth`:

| `auth` | Signs in as | Databases |
|---|---|---|
| `entra` (default for SQL Server) | whoever runs the notebook. On Databricks, use another | SQL Server |
| `{user, password}` | a database login | all |
| `{tenant_id, client_id, client_secret}` | a service principal | SQL Server |
| `{access_token}` | an Entra token that you supply | SQL Server |
| `{fabric_connection: "<id>"}` | the sign-in stored in a Fabric connection | all |

On Databricks, `unity_connection: <name>` with `database` uses a Unity Catalog connection, which holds the server and sign-in.
This needs Databricks Runtime 18 LTS or later and `USE CONNECTION` on the connection; a dedicated cluster also needs `MANAGE`.

Passwords, secrets and tokens are never written in the file. Each is a reference: `{key_vault: url, secret: name}` on Fabric,
`{scope: name, key: name}` on Databricks, or `{env: NAME}`.

SQL Server is read through ODBC when a driver is installed, as it is on Fabric, and otherwise through Spark's JDBC reader.
ODBC is better: where the database allows snapshot isolation, all queries of a table see the same moment and take no locks.
PostgreSQL and MySQL always read each table in one such snapshot when they are connected directly (on MySQL, InnoDB tables
only). `read_only_replica: true` reads SQL Server from a secondary replica.

`run` signs in once to each connection before it checks any table. If that fails, every table on that connection ends as an
error. A wrong password would otherwise be sent for each table, and servers lock a login after a few of those.

### Encryption (TLS)

These apply to direct connections; a pipeline uses the Fabric connection's own settings. Connections are encrypted
(`encrypt: true`) and the server's certificate is checked.

- `ca_file` (PostgreSQL, MySQL, MariaDB): a file with the certificates of the authority that signed the server's
  certificate, for an authority that isn't publicly known. For Amazon RDS, download AWS's certificate bundle; for Google
  Cloud SQL, download the instance's server CA certificate. Upload it to the lakehouse and name it, for example
  `ca_file: /lakehouse/default/Files/certs/rds-bundle.pem`. The certificate must also carry the server name you connect
  with. If it doesn't, as with a Cloud SQL address or the certificates that MySQL makes by itself, add
  `trust_server_certificate: true`: with a `ca_file` the authority is still checked, and only the name isn't. Neither cloud
  service has been tested.
- `trust_server_certificate: true` without a `ca_file`: still encrypted, but the certificate isn't checked, so an impostor
  wouldn't be noticed.
- `encrypt: false`: no encryption. Only for a network you trust.

## Troubleshooting

| What you see | What to do |
|---|---|
| "read through a pipeline, because ..." | Nothing is wrong. For a faster direct connection, fix what it names, or set `driver: pipeline` to skip the attempt |
| Login failed | Correct the user or password. With a Fabric connection that works for the load, try `driver: pipeline` |
| No server named ... can be found from here | Check the name. A server in a private network needs a `fabric_connection` that uses a gateway |
| A certificate error | Set `ca_file`, or see [Encryption](#encryption-tls) |
| The notebook has no default lakehouse, also when a file in `Files/` can't be read or written | Attach one to the notebook |
| Fabric refuses access (401, 403 or 404) | Ask for Contributor in the workspace and access to the connection |
| Several connections have this name | Use the connection's ID |
| "server isn't used with fabric_connection" | Remove the setting it names: the connection already holds it |
| "the columns of a query can't be read this way" | Make the query a view, or use `table` and `filter` |
| `draft_from_pipeline` finds no completed run or no Copy | Run the load once, as Fabric keeps run details for a limited time. For a pipeline that only another one calls, name the calling one |
| "Spark can't tell which calendar the table's old dates are in" (Runtime 1.3) | The table holds dates such as 0001-01-01 and was loaded by a Copy. Run the two `spark.conf.set` lines from the message first |
| MySQL says the address is blocked (1129) | Fix the cause, then ask the database's administrator to flush the host cache |

## Results

With `results` in the settings file, every run adds to four Delta tables:

| Table | One row for each |
|---|---|
| `dqparity_runs` | run |
| `dqparity_checks` | check on a table, with its message and the SQL that ran |
| `dqparity_measures` | value compared, such as the sum of `amount` on both sides |
| `dqparity_mismatches` | difference found in a row |

```sql
SELECT table_name, check_name, message
FROM dq.dqparity_checks
WHERE run_id = (SELECT max_by(run_id, started_at) FROM dq.dqparity_runs)
  AND status IN ('fail', 'error')
```

### What is stored

By default, results hold row counts, sums, differences and the keys of rows that differ, but not the values of single rows:
those are described, as in "text, 12 characters". `show_values: true` stores the values, and `show_keys: false` replaces keys
with a hash. Errors from the database are stored with quoted values taken out.

## What has been tested

| | |
|---|---|
| Fabric Runtime 1.3 (Spark 3.5) and 2.0 (Spark 4.1) | tested, with the native engine on and off |
| SQL database in Fabric, which runs the same engine as Azure SQL Database | tested, over ODBC and JDBC, at compatibility levels 100 to 170 |
| Fabric warehouse as source and as target | tested, over ODBC and JDBC |
| A warehouse as the target of `map_tables`, saved and run from the map file | tested |
| PostgreSQL 19 and 14, MySQL 9.7, 8.0 and 5.7, MariaDB 11.8 | tested from Fabric notebooks, connected directly |
| Reading through a Fabric pipeline, and copying | tested with a Fabric warehouse in place of an outside database |
| Real Fabric connections to sources outside Fabric | tested with a public OData service and CSV files over HTTP: loaded by a pipeline, mapped from it and checked |
| Public databases on the internet: PostgreSQL 16 (FlyBase), MySQL 8.0 (Rfam) and 5.6 (Ensembl) | tested from Fabric notebooks: 19 tables checked clean, and again with planted errors |
| A real Fabric connection to a database outside Fabric | tested with MySQL (Rfam), read directly with the ID from the Connections pane; not yet through a pipeline |
| `copy` of CSV, JSON and Parquet files in a lakehouse, also from a pipeline's run | tested |
| `power_query` without a connection, on Runtime 1.3 and 2.0 | tested |
| `power_query` with a connection, or longer than 230 seconds | not yet |
| `copy` of REST, SharePoint, MongoDB, SAP and other sources not named above | never |
| Oracle, Snowflake, Redshift, BigQuery, Db2, Teradata, SAP HANA and their catalog queries | never |
| Synapse, Greenplum, Vertica, Informix, Presto, Access, Cassandra, Data Explorer, Cosmos DB, Salesforce, Dynamics | never |
| Gateways | not yet |
| Databricks serverless compute (Spark 4.2) | tested with tables of Unity Catalog on both sides: a load and a transformation, right and with planted errors, saved results and the report |
| Reading a database from Databricks | PostgreSQL and MySQL by server name, from serverless compute: 12 tables of two public databases matched, and four planted errors were found. The same with the password in a secret scope, and through Unity Catalog connections to PostgreSQL (FlyBase) and MySQL 8.0 (Rfam). Those servers have an empty password. SQL Server: not yet |
| Databricks clusters and SQL warehouses | not yet |
| Transformations | on Fabric Runtime 1.3 and 2.0 and on Databricks: a shop with two sources and 1,000,000 orders, from the load to monthly totals. The right tables passed, and 15 wrong versions, such as a missing source, an inner join that drops orders and a wrong month, were each found with the right reason. On Fabric also a warehouse table made from one lakehouse table |
| Rules and history tables | on Fabric Runtime 1.3 and 2.0 and on Databricks: 1,000,000 sales, and 100,000 customers with their history. The two right tables passed, and 14 wrong versions were each found with the right rule, such as an old version that wasn't closed, a customer that doesn't exist and data that is three days old. Rules also on a table in a Fabric warehouse and in a SQL database |
| SQL Server on a server of your own, on-premises networks | not yet |
| Sign-in with a service principal or Key Vault | not yet |
| A sign-in that has only `SELECT` | not yet |

A shop database of 20 tables was loaded from MySQL and from PostgreSQL, with ten errors planted, among them a table that was
never loaded and one loaded under another name. The table map, the run and the report named all ten, and nothing else.

On Fabric, 41 pairs of tables with known differences, or none, all gave the expected result, and so did 37 pairs read
through a pipeline. The `duplicates` check was tried on every database in the list, as the source and as the target.

For every database in the list, a table with a column of each common type was copied, and about 25 errors were planted in the
copy, one at a time: a missing row, a cent too much, a time shifted by 5:30 hours, cut text, one changed byte and so on. All
were reported with the right row, column and reason, and nothing else was. One changed value among 300,000 rows was found in
2 to 4 seconds.

## Development

```
pip install -e ".[dev]"
pytest tests/unit          # no Spark or network
pytest tests/spark         # needs Java 17
pytest tests/live          # needs real databases, see tests/live/conftest.py
ruff check . && ruff format --check . && mypy
```

`docs/design.md` describes how it works and is the contract between the modules.

## License

Apache License 2.0. The full text is in the LICENSE file.
