# Databricks notebook source
# MAGIC %md
# MAGIC # TP3 — Corrigé enseignant
# MAGIC
# MAGIC Pipeline indépendant Bronze → Silver → Gold avec branche Delta optionnelle.

# COMMAND ----------

# MAGIC %run ./00_generateur

# COMMAND ----------

from pyspark.sql import Window
from pyspark.sql import functions as F

raw = build_admissions(profile="small")
services = build_services()

CATALOG_NAME = "workspace"
SCHEMA_NAME = "default"
VOLUME_NAME = "episen_tp"
STUDENT_ID = "etudiant_01"
WRITE_ENABLED = False
OUTPUT_ROOT = f"/Volumes/{CATALOG_NAME}/{SCHEMA_NAME}/{VOLUME_NAME}/{STUDENT_ID}/tp3"
BRONZE_PATH = f"{OUTPUT_ROOT}/bronze"
SILVER_PATH = f"{OUTPUT_ROOT}/silver"
GOLD_PATH = f"{OUTPUT_ROOT}/gold"

bronze_df = raw.withColumn("ingested_at", F.current_timestamp())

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
with_quality = joined.withColumn(
    "quality_status",
    F.when(quality_rule, F.lit("valid")).otherwise(F.lit("rejected")),
)
silver_df = with_quality.filter(F.col("quality_status") == "valid").withColumn(
    "review_status", F.lit("pending")
)
rejected_df = with_quality.filter(F.col("quality_status") == "rejected")
assert silver_df.count() + rejected_df.count() == deduplicated.count()

# COMMAND ----------

gold_df = (
    silver_df.withColumn(
        "admission_month", F.date_format(F.col("admission_date"), "yyyy-MM")
    )
    .groupBy("admission_month", "service_code_normalized", "service_name")
    .agg(
        F.count("*").alias("admissions"),
        F.round(
            F.avg(F.datediff(F.col("discharge_date"), F.col("admission_date"))),
            1,
        ).alias("average_stay_days"),
    )
)
check_columns(
    gold_df,
    {"admission_month", "service_code_normalized", "service_name", "admissions", "average_stay_days"},
)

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
assert all(quality_checks.values())
print("Contrôles qualité :", quality_checks)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Vue pseudonymisée
# MAGIC
# MAGIC Le préfixe pédagogique ne protège pas des identifiants prévisibles. En
# MAGIC production, une clé serait gérée séparément dans un service de secrets, avec
# MAGIC contrôle d'accès, rotation et évaluation de réidentification.

# COMMAND ----------

gold_safe = silver_df.select(
    "admission_id",
    "admission_date",
    "service_code_normalized",
    F.sha2(F.concat(F.lit("cours-demo::"), F.col("patient_token")), 256).alias(
        "patient_h"
    ),
)
assert "patient_token" not in gold_safe.columns
assert gold_safe.filter(F.col("patient_h").isNull()).count() == 0
display(gold_safe.limit(10))

# COMMAND ----------

if WRITE_ENABLED:
    bronze_df.write.format("delta").mode("overwrite").save(BRONZE_PATH)
    silver_df.write.format("delta").mode("overwrite").save(SILVER_PATH)
    gold_df.write.format("delta").mode("overwrite").save(GOLD_PATH)

    from delta.tables import DeltaTable

    assert spark.read.format("delta").load(BRONZE_PATH).count() == bronze_df.count()
    assert spark.read.format("delta").load(SILVER_PATH).count() == silver_df.count()
    assert spark.read.format("delta").load(GOLD_PATH).count() == gold_df.count()

    first_id = silver_df.select("admission_id").first()["admission_id"]
    delta_silver = DeltaTable.forPath(spark, SILVER_PATH)
    delta_silver.update(
        condition=F.col("admission_id") == first_id,
        set={"review_status": F.lit("reviewed")},
    )
    updated = spark.read.format("delta").load(SILVER_PATH).filter(
        F.col("admission_id") == first_id
    )
    assert updated.first()["review_status"] == "reviewed"
    display(
        delta_silver.history(3).select(
            "version", "timestamp", "operation", "operationParameters"
        )
    )
    print("OK — écritures Delta, mise à jour et historique.")
else:
    print("Repli en mémoire : le fonctionnement Delta n'est pas démontré.")

print("TP3 corrigé terminé.")
