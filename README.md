# EPISEN — Databricks Lab Assignments

Three progressive three-hour lab assignments introducing Big Data with Spark,
PySpark, and Databricks. All data is **synthetic and reproducible**; it does not
describe any real patient.

## Learning path

| Lab | Topic | Duration |
|---|---|---:|
| [TP1](notebooks/10_tp1_etudiant.py) | Discover Databricks and DataFrames | 3 h |
| [TP2](notebooks/20_tp2_etudiant.py) | Clean, join, aggregate, and compare formats | 3 h |
| [TP3](notebooks/30_tp3_etudiant.py) | Build a small Bronze/Silver/Gold Lakehouse | 3 h |

Each lab includes an executable solution and an
[instructor guide](fiches/).

## Getting started

1. Import or clone the repository into a Databricks **Git folder**.
2. Attach a PySpark-compatible compute resource. Serverless is suitable if the
   workspace administrator allows it.
3. Run `notebooks/00_verification_workspace.py`.
4. Open the student notebook for the selected lab.
5. For writes, follow the [workspace preparation guide](docs/preparation_workspace.md).

The notebooks use **Databricks Python source** format: `# COMMAND ----------`
separators and `# MAGIC` Markdown cells are recognized during import. They can
also be opened as regular Python files.

## Data

`notebooks/00_generateur.py` builds the following without downloading anything:

- a hospital admissions table;
- a service reference table;
- duplicates, null values, invalid dates, and inconsistent labels.

The `small` profile is the default. The `scale_demo` profile is optional and
should not be run without suitable compute and quota. Its actual volume must be
measured; it is not guaranteed to reach exactly 2 GB for every format and
compression ratio.

## Explicit limitations

- Educational pseudonymization is not anonymization.
- Delta history in TP3 illustrates transactions and traceability; it does not
  provide a complete demonstration of every ACID property.
- Without Unity Catalog write permission, run the in-memory variants. They are
  not equivalent to a Delta persistence test.
- Session timeouts, Unity Catalog paths, and features available in the Free
  Edition must be confirmed in the actual workspace.
- Simple educational hashing does not protect predictable production identifiers.

## Local validation

The source notebooks can be checked outside Databricks with:

```bash
python3 -m compileall -q notebooks
python3 scripts/check_notebooks.py
```

These static checks do not replace a test on Databricks.
