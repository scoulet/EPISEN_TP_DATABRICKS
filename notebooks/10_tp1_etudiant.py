# Databricks notebook source
# MAGIC %md
# MAGIC # TP1 — Discover Databricks and PySpark
# MAGIC
# MAGIC **Duration: 3 h — 100% synthetic data.**
# MAGIC
# MAGIC By the end of this session, you will know how to navigate a notebook,
# MAGIC describe a DataFrame, perform simple actions, and understand why Spark does
# MAGIC not work like a regular Python list.
# MAGIC
# MAGIC Run the cells in order with `Shift+Enter`. An error raised by a check is
# MAGIC expected until a `TODO` is resolved.

# COMMAND ----------

# MAGIC %run ./00_generateur

# COMMAND ----------

# MAGIC %md
# MAGIC ## 0. Getting started — 15 min
# MAGIC
# MAGIC A **notebook** organizes text, code, and results. A Markdown cell explains a
# MAGIC decision; a code cell requests an action from Spark.
# MAGIC
# MAGIC Check the attached compute, then run the next two lines.

# COMMAND ----------

print("Spark version:", spark.version)
print("Databricks notebook active.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. First DataFrame — 30 min
# MAGIC
# MAGIC A **DataFrame** is a distributed table: it has named columns, types, and an
# MAGIC execution plan. It must not be confused with a complete Python copy of the
# MAGIC data.

# COMMAND ----------

discovery = spark.createDataFrame(
    [
        ("SVC-URG", "Emergency", 12),
        ("SVC-CAR", "Cardiology", 18),
        ("SVC-PED", "Pediatrics", 9),
    ],
    ["service_id", "service_name", "beds"],
)

print("Columns:", discovery.columns)
discovery.printSchema()
display(discovery)

# COMMAND ----------

# TODO 1 — create a filter that keeps only services with more than 10 beds.
# Why? Avoid transferring more rows than necessary once a rule is known.
large_services = discovery  # Replace this value with a filter.
display(large_services)

# COMMAND ----------

# Self-check 1
assert set(large_services.select("service_id").rdd.flatMap(lambda x: x).collect()) == {
    "SVC-CAR",
    "SVC-URG",
}, "The filter on beds is not correct yet."
print("OK — service filter.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Load the main dataset — 25 min
# MAGIC
# MAGIC The generator creates only fictional identifiers. It returns a **lazy**
# MAGIC operation: no row is materialized until an action such as `count`, `show`,
# MAGIC or a write is requested.

# COMMAND ----------

admissions = build_admissions(profile="small")
services = build_services()

print("Example columns:", admissions.columns)
admissions.printSchema()
display(admissions.limit(10))

# COMMAND ----------

# TODO 2 — count the rows. Also inspect the physical plan with explain().
# At this scale, count() is a fast and useful action for confirming the dataset.
admission_count = 0
print("Row count:", admission_count)
# TODO 2bis — call admissions.explain() on the next line.

# COMMAND ----------

assert admission_count > PROFILES["small"], "Include duplicates in count() as well."
assert "patient_token" in admissions.columns
print("OK — admissions generated and count is consistent.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Select and filter — 35 min
# MAGIC
# MAGIC `select` limits columns; `filter` limits rows. These operations gradually
# MAGIC reduce useful data without modifying the original source.

# COMMAND ----------

from pyspark.sql import functions as F

# TODO 3 — keep admission_id, patient_token, service_code, and age, then keep only
# ages strictly below 30.
young_admissions = admissions  # TODO
display(young_admissions.limit(10))

# COMMAND ----------

check_columns(
    young_admissions,
    {"admission_id", "patient_token", "service_code", "age"},
    "Selection of fictional young patients",
)
assert young_admissions.filter(F.col("age") >= 30).limit(1).count() == 0
print("OK — selection and filter.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Add information — 25 min
# MAGIC
# MAGIC `withColumn` does not "modify" the original DataFrame: it creates a new,
# MAGIC enriched plan. An explicit operation is easier to verify than an implicit
# MAGIC transformation.

# COMMAND ----------

# TODO 4 — add age_group = "minor" if age < 18, otherwise "adult".
# This exercise only prepares for a future aggregate indicator.
classified = admissions  # TODO
display(classified.select("admission_id", "age", "age_group").limit(10))

# COMMAND ----------

assert "age_group" in classified.columns
assert classified.filter(F.col("age") < 18).filter(F.col("age_group") != "minor").count() == 0
print("OK — age category.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Save, then read back — 30 min
# MAGIC
# MAGIC CSV is easy to open but has limitations. Reading data back matters: a
# MAGIC successful write does not yet guarantee that the read schema is the one
# MAGIC expected.

# COMMAND ----------

CATALOG_NAME = "workspace"
SCHEMA_NAME = "default"
VOLUME_NAME = "episen_tp"
STUDENT_ID = "etudiant_01"
WRITE_ENABLED = False

OUTPUT_ROOT = f"/Volumes/{CATALOG_NAME}/{SCHEMA_NAME}/{VOLUME_NAME}/{STUDENT_ID}/tp1"
CSV_PATH = f"{OUTPUT_ROOT}/admissions_csv"

# COMMAND ----------

if WRITE_ENABLED:
    # TODO 5 — write classified as CSV with a header and overwrite mode.
    # TODO 5bis — read the file back into reloaded.
    reloaded = None
    print(reloaded.printSchema())
    assert reloaded.count() == classified.count()
    print("OK — CSV write and read-back.")
else:
    print("Write skipped: an accessible Unity Catalog volume is required.")
    print("Discuss orally: type inference, CSV schema, and separator characters.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Challenge, verification, and recap — 20 min
# MAGIC
# MAGIC 1. Display the five most frequent services **without converting the entire
# MAGIC DataFrame to a Python list**.
# MAGIC 2. Explain the difference between a transformation and an action.
# MAGIC 3. Name one piece of information CSV does not preserve as well as a typed
# MAGIC format.

# COMMAND ----------

# TODO 6 — compute a service_counts DataFrame with service_code and n columns.
service_counts = admissions  # TODO
display(service_counts.orderBy(F.desc("n")).limit(5))

# COMMAND ----------

check_columns(service_counts, {"service_code", "n"})
assert service_counts.count() > 1
print("OK — aggregation by service.")
print("Recap: your data went from generation to filtering without global collection.")
