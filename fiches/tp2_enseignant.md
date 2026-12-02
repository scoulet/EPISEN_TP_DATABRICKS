# Instructor Guide — TP2

## Learning objectives

- Measure defects before transformation.
- Cast and normalize columns.
- Deduplicate with a window.
- Perform an explainable left join.
- Separate valid data and rejects without loss.
- Build aggregates, then compare CSV and Parquet without unmeasured performance
  claims.

## Schedule — 180 minutes

| Exercise | Duration | Purpose |
|---|---:|---|
| Initial diagnosis | 20 min | Count anomalies and motivate cleaning |
| Typing and nulls | 35 min | Invalid dates and normalization |
| Deduplication | 25 min | `Window` and a documented choice |
| Join | 30 min | Reference table and rejection of unknown codes |
| Business rules and rejects | 25 min | Logical complement, no lost rows |
| Aggregations | 20 min | Volumes and lengths of stay |
| Partitions and formats | 15 min | Distinguish memory and storage |
| Recap | 10 min | Pedagogical restatement |
| **Total** | **180 min** | |

## Key teaching points

- A null value can come from the source or from a failed cast.
- Inconsistent case produces different business groups.
- Choosing one row from duplicates must be defined; this dataset contains exact
  duplicates for simplicity.
- A left join makes unknown codes visible; an inner join would immediately
  remove them.
- Rejects are an analysis queue, not an opaque trash bin.
- `repartition(4, ...)` organizes a plan; `partitionBy(...)` during a write
  organizes directories.
- CSV is text-based and requires a schema at read time. Parquet is columnar,
  typed, and column-compressed. Measure time and size before drawing conclusions.

## Common errors

| Symptom | Cause | Response |
|---|---|---|
| All dates become `NULL` | Wrong format supplied | Display examples and check `yyyy-MM-dd` |
| Inconsistent reject count | Negation of a nullable predicate | Use `~valid_rule | valid_rule.isNull()` |
| Duplicates remain | Window not partitioned by identifier | Inspect `partitionBy("admission_id")` |
| Join multiplies rows | Non-unique reference table | Check service uniqueness first |
| Parquet is not "faster" in the test | Dataset too small and different caches | Explain the biases; do not generalize |

## Expected answers

- The initial count exposes duplicates through `rows > distinct_admissions`.
- `to_date` returns `NULL` for impossible dates.
- The admission identifier must be unique after the window.
- The conservation test is:
  `valid_admissions.count() + rejected_admissions.count() == enriched.count()`.

## Instructor verification

Run `21_tp2_corrige.py`. The writing section remains optional but must be
tested on the target volume before class. The high-volume profile is not part of
the timed exercise.
