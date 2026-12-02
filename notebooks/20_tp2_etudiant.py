# Databricks notebook source
# MAGIC %md
# MAGIC # TP2 — Transform data at scale
# MAGIC
# MAGIC **Duration: 3 h — synthetic data.**
# MAGIC
# MAGIC We will make admissions usable: cast dates, handle missing values, remove
# MAGIC duplicates, join the reference table, and aggregate. Every reject must remain
# MAGIC explainable.

# COMMAND ----------

# MAGIC %run ./00_generateur

# COMMAND ----------

from pyspark.sql import Window
from pyspark.sql import functions as F

raw_admissions = build_admissions(profile="small")
services = build_services()
print("Raw rows:", raw_admissions.count())
display(raw_admissions.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Measure before cleaning — 20 min
# MAGIC
# MAGIC A useful business rule must be quantified before it is applied. Otherwise,
# MAGIC an ingestion error could be hidden instead of corrected.

# COMMAND ----------

raw_quality = raw_admissions.select(
    F.count("*").alias("rows"),
    F.count_distinct("admission_id").alias("distinct_admissions"),
    F.sum(F.col("patient_token").isNull().cast("int")).alias("missing_patients"),
    F.sum(F.col("service_code").isNull().cast("int")).alias("missing_services"),
)
display(raw_quality)

# COMMAND ----------

# TODO 1 — count rows with an admission type of "scheduled" or "SCHEDULED"
# using lower().
inconsistent_case_count = 0
print("Cases to normalize:", inconsistent_case_count)

# COMMAND ----------

assert inconsistent_case_count > 0
print("OK — case inconsistency measured.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Casting and null values — 35 min
# MAGIC
# MAGIC A date received as text may be invalid. Casting must therefore create a
# MAGIC controlled null value, and a rule must then decide whether to reject the row.

# COMMAND ----------

typed = (
    raw_admissions.withColumn(
        "admission_date",
        F.to_date(F.col("admission_date_raw"), "yyyy-MM-dd"),
    )
    .withColumn(
        "discharge_date",
        F.to_date(F.col("discharge_date_raw"), "yyyy-MM-dd"),
    )
    .withColumn("service_code_normalized", F.upper(F.trim(F.col("service_code"))))
    .withColumn("admission_type", F.lower(F.trim(F.col("admission_type_raw"))))
)

# TODO 2 — count admission dates that became NULL.
invalid_admission_dates = 0
display(
    typed.filter(F.col("admission_date").isNull()).select(
        "admission_id", "admission_date_raw"
    )
)

# COMMAND ----------

assert invalid_admission_dates > 0
check_columns(
    typed,
    {"admission_date", "discharge_date", "service_code_normalized", "admission_type"},
)
print("OK — typed columns and invalid values are visible.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Deduplicate — 25 min
# MAGIC
# MAGIC Two rows with the same `admission_id` can double an indicator. Assign a rank
# MAGIC per identifier, then keep only one occurrence. The duplicates here are
# MAGIC exact; a real selection rule must be documented.

# COMMAND ----------

# TODO 3 — define a window by admission_id, ordered by admission_date_raw, then
# keep row_number == 1 in deduplicated.
deduplicated = typed  # TODO

# COMMAND ----------

assert deduplicated.count() == deduplicated.select("admission_id").distinct().count()
print("OK — admission_id is unique after deduplication.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Join the reference table — 30 min
# MAGIC
# MAGIC An inner join excludes unknown codes. We first use a left join to
# MAGIC **observe** admissions that have no matching service.

# COMMAND ----------

enriched = deduplicated.alias("a").join(
    services.alias("s"),
    F.col("a.service_code_normalized") == F.col("s.service_code"),
    "left",
).select("a.*", "s.service_name", "s.service_family")

# TODO 4 — count rows where service_name is null.
unknown_service_count = 0
print("Admissions with unknown service:", unknown_service_count)
display(enriched.filter(F.col("service_name").isNull()).limit(10))

# COMMAND ----------

assert "service_name" in enriched.columns
assert unknown_service_count > 0
print("OK — the join kept potential rejects visible.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Separate valid rows and rejects — 25 min
# MAGIC
# MAGIC A valid row must have a patient identifier, a known service, and consistent
# MAGIC dates. Rejects are retained for correction; they are not silently erased.

# COMMAND ----------

valid_rule = (
    F.col("patient_token").isNotNull()
    & F.col("admission_date").isNotNull()
    & F.col("discharge_date").isNotNull()
    & (F.col("discharge_date") >= F.col("admission_date"))
    & F.col("service_name").isNotNull()
)

# TODO 5 — create valid_admissions by applying valid_rule.
# Create rejected_admissions as its logical complement, handling NULLs.
valid_admissions = enriched  # TODO
rejected_admissions = enriched  # TODO

print("Valid:", valid_admissions.count())
print("Rejects:", rejected_admissions.count())
assert valid_admissions.count() + rejected_admissions.count() == enriched.count()
print("OK — no rows lost between valid data and rejects.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Aggregate — 20 min
# MAGIC
# MAGIC Aggregations move data closer to a business use. Here, we calculate volume by
# MAGIC service and average length of stay.

# COMMAND ----------

# TODO 6 — group by service_code_normalized and service_name.
# Compute n with count(*) and average_stay_days with datediff then avg, rounded to 1.
service_metrics = valid_admissions  # TODO
display(service_metrics.orderBy(F.desc("n")))

# COMMAND ----------

check_columns(service_metrics, {"service_code_normalized", "service_name", "n", "average_stay_days"})
assert service_metrics.count() > 0
print("OK — aggregate metrics.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Partitioning and formats — 25 min
# MAGIC
# MAGIC `repartition` organizes a computation into in-memory partitions.
# MAGIC `partitionBy` can organize files on disk. These are different operations.
# MAGIC Do not conclude that one format is faster without measuring your actual
# MAGIC workload.

# COMMAND ----------

repartitioned = valid_admissions.repartition(4, "service_code_normalized")
print("Logical partitions:", repartitioned.rdd.getNumPartitions())
repartitioned.groupBy("service_code_normalized").count().explain()

CATALOG_NAME = "workspace"
SCHEMA_NAME = "default"
VOLUME_NAME = "episen_tp"
STUDENT_ID = "etudiant_01"
WRITE_ENABLED = False
OUTPUT_ROOT = f"/Volumes/{CATALOG_NAME}/{SCHEMA_NAME}/{VOLUME_NAME}/{STUDENT_ID}/tp2"

# COMMAND ----------

if WRITE_ENABLED:
    # TODO 7 — write CSV and then Parquet to the paths below.
    csv_path = f"{OUTPUT_ROOT}/admissions_csv"
    parquet_path = f"{OUTPUT_ROOT}/admissions_parquet"
    # Write valid_admissions in both formats.
    csv_read = spark.read.option("header", "true").csv(csv_path)
    parquet_read = spark.read.parquet(parquet_path)
    print("CSV schema:\n", csv_read.schema.simpleString())
    print("Parquet schema:\n", parquet_read.schema.simpleString())
else:
    print("Practical comparison disabled: observe the schema and typed columns in memory.")
    print("CSV stores each value as text; Parquet preserves a schema and types.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Recap — 10 min
# MAGIC
# MAGIC Describe: a value to reject, a normalization, a left join, the benefit of
# MAGIC retaining rejects, and the difference between an in-memory partition and a
# MAGIC file partition.
