# Changes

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
