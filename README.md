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

## Import directly from Git into Databricks

Repository URL:
`https://github.com/scoulet/EPISEN_TP_DATABRICKS.git`

1. In Databricks, open **Workspace**.
2. Select **Create → Git folder**.
3. Paste the repository URL above.
4. Select **Git provider: GitHub**, branch **main**, and a destination folder.
5. Confirm the creation. The whole repository is now linked to Git; no ZIP or
   individual notebook upload is required.
6. Attach a PySpark-compatible compute resource. Serverless is suitable if the
   workspace administrator allows it.
7. Run `notebooks/00_verification_workspace.py`.
8. Open the student notebook for the selected lab.
9. For writes, follow the [workspace preparation guide](docs/preparation_workspace.md).

The notebooks use **Databricks Python source** format: `# COMMAND ----------`
separators and `# MAGIC` Markdown cells are recognized during import. They can
also be opened as regular Python files.

Because all labs and the shared generator stay in the same Git folder, relative
`%run ./00_generateur` calls continue to work. Use the Git folder's **Pull**
action to retrieve future repository updates.

The repository is public, so students do not need a GitHub account merely to
clone it. A configured GitHub credential is required only if students must push
changes; run-only students can keep the folder in read-only use.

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
