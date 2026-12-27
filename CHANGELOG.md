# Changes

## 0.7.0

- **Rules on the data:** `dqparity.rules()` checks unique keys, values that must be there, allowed values, ranges, references to
  another table, conditions of your own and how new the data is. Each rule fails the table or only warns. The report shows how
  many rows break it, and which. Rules work on tables in a lakehouse, a catalog, a warehouse or a database.
- **History tables (SCD type 2):** `dqparity.expect(..., history={"from": ..., "to": ..., "current": ...})` compares the current
  rows with the input and checks the periods of all versions: one current row for each key, no overlaps and no gaps.
- **Databricks:** a Unity Catalog connection that can't reach its server now says what to check.

## 0.6.0 (2026-12-27)

Everything since 0.3.0. Versions 0.4.0 and 0.5.0 weren't published.

- **Transformations:** `dqparity.transformations()` and `dqparity.expect()` say what a silver or gold table should hold,
  and a run compares the table with that. Filters, calculated columns, the latest row for each key, `union`, `join`,
  `group_by` with `totals`, or a query of your own.
- **Causes:** a failed transformation names the likely mistake, such as an inner join that drops rows, a join that doubles
  them or a source that was left out.
- **One report for all steps:** `dqparity.run([load, steps])` checks the load and the transformations together, and names
  the first wrong table.
- **`metrics`:** choose what to compare: schema, row count, duplicates, nulls, sum, min, max, text length and rows.
- **Databricks:** PostgreSQL and MySQL can be compared with tables in Unity Catalog.
- A new report page, and a logo.

## 0.3.0 (2026-12-26)

First public version: compares source databases with the tables loaded from them, on Microsoft Fabric.
