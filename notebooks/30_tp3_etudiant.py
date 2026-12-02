# Databricks notebook source
# MAGIC %md
# MAGIC # TP3 — Build a small Data Lakehouse
# MAGIC
# MAGIC **Duration: 3 h — synthetic data.**
# MAGIC
# MAGIC We will materialize three logical layers:
# MAGIC
# MAGIC - **Bronze**: faithful copy of the ingested data;
# MAGIC - **Silver**: cleaned and checked data;
# MAGIC - **Gold**: data ready for an indicator.
# MAGIC
# MAGIC Layers primarily describe responsibilities. They can become separate paths
# MAGIC or tables if storage allows.

# COMMAND ----------

# MAGIC %run ./00_generateur

# COMMAND ----------

from pyspark.sql import Window
from pyspark.sql import functions as F

raw = build_admissions(profile="small")
services = build_services()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Configuration — 15 min
# MAGIC
# MAGIC Unity Catalog governs volume paths. With minimal permissions, we can run the
# MAGIC pipeline with in-memory DataFrames; however, that is not a Delta
# MAGIC demonstration.

# COMMAND ----------

CATALOG_NAME = "workspace"
SCHEMA_NAME = "default"
VOLUME_NAME = "episen_tp"
STUDENT_ID = "etudiant_01"
WRITE_ENABLED = False
OUTPUT_ROOT = f"/Volumes/{CATALOG_NAME}/{SCHEMA_NAME}/{VOLUME_NAME}/{STUDENT_ID}/tp3"

BRONZE_PATH = f"{OUTPUT_ROOT}/bronze"
SILVER_PATH = f"{OUTPUT_ROOT}/silver"
GOLD_PATH = f"{OUTPUT_ROOT}/gold"
print("Root:", OUTPUT_ROOT)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Bronze — preserve ingestion — 25 min
# MAGIC
# MAGIC Bronze keeps a record as faithfully as possible, including defects. Adding
# MAGIC an ingestion timestamp is a traceability transformation, not content
# MAGIC cleaning.

# COMMAND ----------

# TODO 1 — add ingested_at with current_timestamp() to bronze_df.
bronze_df = raw  # TODO
check_columns(bronze_df, {"admission_id", "admission_date_raw", "ingested_at"})
display(bronze_df.limit(10))

# COMMAND ----------

if WRITE_ENABLED:
    bronze_df.write.format("delta").mode("overwrite").save(BRONZE_PATH)
    assert spark.read.format("delta").load(BRONZE_PATH).count() == bronze_df.count()
    print("OK — Bronze written to Delta.")
else:
    print("Bronze retained in memory for this lab; no Delta persistence.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Silver — clean and document — 35 min
# MAGIC
# MAGIC Silver is not vaguely "better Bronze." It applies explicit contracts here:
# MAGIC typing, uniqueness, known service, present patient, and valid dates.

# COMMAND ----------

typed = (
    bronze_df.withColumn("admission_date", F.to_date("admission_date_raw", "yyyy-MM-dd"))
    .withColumn("discharge_date", F.to_date("discharge_date_raw", "yyyy-MM-dd"))
    .withColumn("service_code_normalized", F.upper(F.trim(F.col("service_code"))))
    .withColumn("admission_type", F.lower(F.trim(F.col("admission_type_raw"))))
)

dedup_window = Window.partitionBy("admission_id").orderBy("admission_date_raw")
deduplicated = (
    typed.withColumn("duplicate_rank", F.row_number().over(dedup_window))
    .filter(F.col("duplicate_rank") == 1)
    .drop("duplicate_rank")
)

joined = deduplicated.alias("a").join(
    services.alias("s"),
    F.col("a.service_code_normalized") == F.col("s.service_code"),
    "left",
).select("a.*", "s.service_name", "s.service_family")

quality_rule = (
    F.col("patient_token").isNotNull()
    & F.col("admission_date").isNotNull()
    & F.col("discharge_date").isNotNull()
    & (F.col("discharge_date") >= F.col("admission_date"))
    & F.col("service_name").isNotNull()
)

# TODO 2 — add quality_status ("valid" or "rejected"), then separate silver_df
# and rejected_df. Add review_status="pending" to silver_df: the column must
# exist before the Delta write. The goal is to retain two populations.
with_quality = joined  # TODO
silver_df = with_quality  # TODO
rejected_df = with_quality  # TODO

# COMMAND ----------

assert silver_df.count() + rejected_df.count() == deduplicated.count()
assert silver_df.filter(F.col("quality_status") != "valid").count() == 0
assert rejected_df.filter(F.col("quality_status") != "rejected").count() == 0
print("OK — valid and invalid rows separated without loss.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Gold — expose an indicator — 25 min
# MAGIC
# MAGIC Gold does not copy Silver: it reduces granularity to answer a question.
# MAGIC Here: how many admissions per month and service, with what average duration?

# COMMAND ----------

# TODO 3 — use silver_df to create admission_month in yyyy-MM format, then group
# by admission_month, service_code_normalized, and service_name.
# Name the metrics admissions and average_stay_days.
gold_df = silver_df  # TODO
display(gold_df.orderBy("admission_month", "service_name").limit(20))

# COMMAND ----------

check_columns(
    gold_df,
    {"admission_month", "service_code_normalized", "service_name", "admissions", "average_stay_days"},
)
assert gold_df.count() > 0
print("OK — Gold layer aggregated.")

# COMMAND ----------

if WRITE_ENABLED:
    silver_df.write.format("delta").mode("overwrite").save(SILVER_PATH)
    gold_df.write.format("delta").mode("overwrite").save(GOLD_PATH)
    assert spark.read.format("delta").load(SILVER_PATH).count() == silver_df.count()
    assert spark.read.format("delta").load(GOLD_PATH).count() == gold_df.count()
    print("OK — Silver and Gold persisted in Delta.")
else:
    print("Silver and Gold available in memory only.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Delta update and history — 25 min
# MAGIC
# MAGIC Delta records file versions and a transaction log. We update one specific
# MAGIC row and observe its history. This illustrates a transaction and its
# MAGIC traceability, not every ACID property.

# COMMAND ----------

if WRITE_ENABLED:
    from delta.tables import DeltaTable

    first_id = silver_df.select("admission_id").first()["admission_id"]
    table = DeltaTable.forPath(spark, SILVER_PATH)
    # TODO 4 — update first_id to "reviewed" with DeltaTable.update.
    table.update(
        condition=F.col("admission_id") == first_id,
        set={"review_status": F.lit("reviewed")},
    )
    display(table.history(2).select("version", "timestamp", "operation", "operationParameters"))
    updated = spark.read.format("delta").load(SILVER_PATH).filter(
        F.col("admission_id") == first_id
    )
    assert updated.first()["review_status"] == "reviewed"
    print("OK — update visible and Delta history available.")
else:
    print("Delta demonstration not run: permissions or volume unavailable.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Quality and privacy — 35 min
# MAGIC
# MAGIC Synthetic data avoids the risks of a real patient dataset, but the rules
# MAGIC remain relevant to sensitive contexts: minimize columns, control
# MAGIC identifiers, and limit exports.

# COMMAND ----------

quality_checks = {
    "unique_admission_id": silver_df.select("admission_id").distinct().count()
    == silver_df.count(),
    "known_dates": silver_df.filter(
        F.col("admission_date").isNull() | F.col("discharge_date").isNull()
    ).count()
    == 0,
    "known_services": silver_df.filter(F.col("service_name").isNull()).count() == 0,
}
print(quality_checks)
assert all(quality_checks.values())

# COMMAND ----------

# TODO 5 — build pseudonymized patient_h with sha2. Keep only admission_id,
# admission_date, service_code_normalized, and patient_h.
# Important: this educational hash is not anonymization.
gold_safe = silver_df  # TODO
check_columns(
    gold_safe,
    {"admission_id", "admission_date", "service_code_normalized", "patient_h"},
)
assert "patient_token" not in gold_safe.columns
assert gold_safe.filter(F.col("patient_h").isNull()).count() == 0
print("OK — direct identifier absent from the result.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Recap — 20 min
# MAGIC
# MAGIC 1. What responsibilities would you assign to each layer?
# MAGIC 2. Why are rejects retained?
# MAGIC 3. What evidence of Delta history do you obtain here?
# MAGIC 4. Why is pseudonymization not anonymization?
# MAGIC 5. What additional permissions would be needed in production?
