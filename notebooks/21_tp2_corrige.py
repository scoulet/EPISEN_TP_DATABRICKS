# Databricks notebook source
# MAGIC %md
# MAGIC # TP2 — Corrigé enseignant
# MAGIC
# MAGIC Ce notebook exécute le TP2 complet et reste indépendant du notebook étudiant.

# COMMAND ----------

# MAGIC %run ./00_generateur

# COMMAND ----------

from pyspark.sql import Window
from pyspark.sql import functions as F

raw_admissions = build_admissions(profile="small")
services = build_services()

inconsistent_case_count = raw_admissions.filter(
    F.lower(F.col("admission_type_raw")) == "programme"
).count()
assert inconsistent_case_count > 0
display(raw_admissions.groupBy("admission_type_raw").count())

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
invalid_admission_dates = typed.filter(F.col("admission_date").isNull()).count()
assert invalid_admission_dates > 0

# COMMAND ----------

admission_window = Window.partitionBy("admission_id").orderBy("admission_date_raw")
deduplicated = typed.withColumn(
    "duplicate_rank", F.row_number().over(admission_window)
).filter(F.col("duplicate_rank") == 1).drop("duplicate_rank")
assert deduplicated.count() == deduplicated.select("admission_id").distinct().count()

enriched = deduplicated.alias("a").join(
    services.alias("s"),
    F.col("a.service_code_normalized") == F.col("s.service_code"),
    "left",
).select("a.*", "s.service_name", "s.service_family")
unknown_service_count = enriched.filter(F.col("service_name").isNull()).count()
assert unknown_service_count > 0

# COMMAND ----------

valid_rule = (
    F.col("patient_token").isNotNull()
    & F.col("admission_date").isNotNull()
    & F.col("discharge_date").isNotNull()
    & (F.col("discharge_date") >= F.col("admission_date"))
    & F.col("service_name").isNotNull()
)
valid_admissions = enriched.filter(valid_rule)
rejected_admissions = enriched.filter(~valid_rule | valid_rule.isNull())
assert valid_admissions.count() + rejected_admissions.count() == enriched.count()
print("Lignes valides :", valid_admissions.count())
print("Lignes rejetées :", rejected_admissions.count())

# COMMAND ----------

service_metrics = (
    valid_admissions.groupBy("service_code_normalized", "service_name")
    .agg(
        F.count("*").alias("n"),
        F.round(
            F.avg(
                F.datediff(F.col("discharge_date"), F.col("admission_date"))
            ),
            1,
        ).alias("average_stay_days"),
    )
)
display(service_metrics.orderBy(F.desc("n")))

repartitioned = valid_admissions.repartition(4, "service_code_normalized")
print("Partitions logiques :", repartitioned.rdd.getNumPartitions())
repartitioned.groupBy("service_code_normalized").count().explain()

# COMMAND ----------

CATALOG_NAME = "workspace"
SCHEMA_NAME = "default"
VOLUME_NAME = "episen_tp"
STUDENT_ID = "etudiant_01"
WRITE_ENABLED = False
OUTPUT_ROOT = f"/Volumes/{CATALOG_NAME}/{SCHEMA_NAME}/{VOLUME_NAME}/{STUDENT_ID}/tp2"

if WRITE_ENABLED:
    csv_path = f"{OUTPUT_ROOT}/admissions_csv"
    parquet_path = f"{OUTPUT_ROOT}/admissions_parquet"
    valid_admissions.write.mode("overwrite").option("header", "true").csv(csv_path)
    valid_admissions.write.mode("overwrite").partitionBy(
        "service_code_normalized"
    ).parquet(parquet_path)
    csv_read = spark.read.option("header", "true").csv(csv_path)
    parquet_read = spark.read.parquet(parquet_path)
    assert csv_read.count() == parquet_read.count() == valid_admissions.count()
    print("Schéma CSV :", csv_read.schema.simpleString())
    print("Schéma Parquet :", parquet_read.schema.simpleString())
    display(parquet_read.limit(10))
else:
    print("Repli en mémoire : comparaison de format non exécutée.")

print("TP2 corrigé terminé.")
