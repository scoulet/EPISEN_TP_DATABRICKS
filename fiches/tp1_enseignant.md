# Instructor Guide — TP1

## Learning objectives

- Navigate a Databricks notebook and run a cell.
- Distinguish between Spark actions and transformations.
- Build and describe a DataFrame.
- Select, filter, enrich, and aggregate data.
- Explain CSV reading limitations and read data back when the workspace allows.

## Schedule — 180 minutes

| Exercise | Duration | Purpose |
|---|---:|---|
| Getting started | 15 min | Compute, cells, execution order |
| First DataFrame and filter | 30 min | Schema, rows, columns, and `filter` |
| Loading the main dataset | 25 min | Generation, `count` action, lazy evaluation |
| Selecting and filtering | 35 min | Reducing columns, then rows |
| Adding a category | 25 min | Immutability and `withColumn` |
| Writing/reading back | 30 min | Optional persistence and CSV schema |
| Challenge and recap | 20 min | Aggregation without global collection |
| **Total** | **180 min** | |

## Key teaching points

- `spark` is the Spark session already provided by Databricks.
- A DataFrame describes distributed computation, not an immediately
  materialized Python result.
- `.collect()` brings rows to the driver; applying it to an entire large dataset
  is dangerous.
- Lazy evaluation lets Spark optimize a plan, but actions are not free.
- `PAT-SYN-*` identifiers are artificial and do not correspond to any patient.
- CSV is interoperable but does not naturally carry a robust Spark schema.

## Common errors

| Symptom | Likely diagnosis | Teaching response |
|---|---|---|
| A variable does not exist | Cells run out of order | Restart the kernel and rerun from the top |
| `AnalysisException` on a column | Missing name or case mismatch | Display `df.columns`, then `printSchema()` |
| Unchanged result after `filter` | Result was not assigned | Show that DataFrames are immutable |
| Very slow `display` | Too much data or a large action | Start with `limit` |
| Write refused | Missing Unity Catalog permissions | Enable the fallback and do not blame Spark |
| `reloaded` has different types | CSV read without or with incorrect inference | Show the inferred read schema |

## Quick solutions

- `large_services = discovery.filter(F.col("beds") > 10)`
- `young_admissions = admissions.select(...).filter(F.col("age") < 30)`
- `classified = admissions.withColumn("age_group", F.when(...))`
- `service_counts = admissions.groupBy("service_code").agg(F.count("*").alias("n"))`

## Instructor verification

Run `11_tp1_corrige.py` on real compute. Separately validate
`WRITE_ENABLED = True` with real catalog, schema, and volume names. Local static
checks do not prove this compatibility.
