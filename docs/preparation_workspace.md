# Prepare the Databricks workspace

## Direct Git import

Use Databricks **Git folders** rather than uploading notebook files one by one.
This preserves notebook relationships and lets students pull updates.

1. In **Workspace**, select **Create → Git folder**.
2. Enter:
   `https://github.com/scoulet/EPISEN_TP_DATABRICKS.git`.
3. Select the **GitHub** provider, branch **main**, and a destination folder.
4. Confirm, then open `notebooks/00_verification_workspace.py`.
5. Attach compute authorized by your institution.
6. Run all its cells.

There is no need to create a classic cluster, a DBFS mount, or AWS/Azure/GCP
credentials. Cloning this public repository does not require students to push
with a GitHub account.

Do not use **Workspace → Import → File** for the complete course: that method can
break the repository layout and requires separate imports of the shared
generator. If a workspace policy blocks Git folders, ask the administrator to
allow GitHub access for the repository.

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
