# Prepare the Databricks workspace

## Deployment without cloud credentials

1. Import the repository as a **Git folder** from its GitHub URL.
2. Open `notebooks/00_verification_workspace.py`.
3. Attach compute authorized by your institution.
4. Run all its cells.

There is no need to create a classic cluster, a DBFS mount, or AWS/Azure/GCP
credentials.

## Prepare Unity Catalog, if the instructor has permissions

Choose a dedicated catalog and schema. For example, the administrator can
create an `episen_tp` volume and grant students permission to use the catalog,
schema, and volume.

In the notebooks, set:

```python
CATALOG_NAME = "workspace"
SCHEMA_NAME = "episen"
VOLUME_NAME = "tp"
STUDENT_ID = "etudiant_01"
```

Each student must write to their own subfolder:
`/Volumes/<catalog>/<schema>/<volume>/<student_id>`.

Never run `DROP`, `overwrite`, or `DELETE` on a shared resource that does not
contain the student's identifier.

## Fallback without a volume or Delta

- Keep `WRITE_ENABLED = False`.
- Run DataFrame operations, cleaning, joins, aggregations, and checks in memory.
- For TP3, observe a `Bronze/Silver/Gold` simulation using DataFrames.
- Tell students that this variant validates neither persistence, Delta history,
  nor transactional operations.

## Before class

- Test creating a simple DataFrame and using `spark`.
- Test a real student account, including read/write permissions.
- Check the actual cell duration with `small`.
- Do not run `scale_demo` during a regular class.
- Measure the occupied space before announcing a size.
