# Databricks notebook source
# MAGIC %md
# MAGIC # TP1 — Corrigé enseignant
# MAGIC
# MAGIC Corrigé indépendant : exécutez-le du début à la fin après avoir attaché un compute.

# COMMAND ----------

# MAGIC %run ./00_generateur

# COMMAND ----------

from pyspark.sql import functions as F

print("Version Spark :", spark.version)

discovery = spark.createDataFrame(
    [
        ("SVC-URG", "Urgences", 12),
        ("SVC-CAR", "Cardiologie", 18),
        ("SVC-PED", "Pédiatrie", 9),
    ],
    ["service_id", "service_name", "beds"],
)
large_services = discovery.filter(F.col("beds") > 10)
assert set(row["service_id"] for row in large_services.collect()) == {
    "SVC-CAR",
    "SVC-URG",
}
display(large_services)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Admissions synthétiques
# MAGIC
# MAGIC `count` déclenche un job Spark. `limit`, `select` et `filter` construisent un
# MAGIC plan tant qu'une action n'est pas demandée.

# COMMAND ----------

admissions = build_admissions(profile="small")
services = build_services()
admission_count = admissions.count()
admissions.explain()
admissions.printSchema()
display(admissions.limit(10))

assert admission_count > PROFILES["small"]
assert "patient_token" in admissions.columns
print("OK —", admission_count, "lignes, doublons inclus.")

# COMMAND ----------

young_admissions = admissions.select(
    "admission_id", "patient_token", "service_code", "age"
).filter(F.col("age") < 30)
assert young_admissions.filter(F.col("age") >= 30).limit(1).count() == 0
display(young_admissions.limit(10))

# COMMAND ----------

classified = admissions.withColumn(
    "age_group",
    F.when(F.col("age") < 18, F.lit("mineur")).otherwise(F.lit("adulte")),
)
assert classified.filter(
    (F.col("age") < 18) & (F.col("age_group") != "mineur")
).count() == 0
display(classified.select("admission_id", "age", "age_group").limit(10))

# COMMAND ----------

service_counts = admissions.groupBy("service_code").agg(F.count("*").alias("n"))
check_columns(service_counts, {"service_code", "n"})
display(service_counts.orderBy(F.desc("n")).limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Sauvegarde optionnelle
# MAGIC
# MAGIC Activez uniquement après configuration d'un volume accessible.

# COMMAND ----------

CATALOG_NAME = "workspace"
SCHEMA_NAME = "default"
VOLUME_NAME = "episen_tp"
STUDENT_ID = "etudiant_01"
WRITE_ENABLED = False
OUTPUT_ROOT = f"/Volumes/{CATALOG_NAME}/{SCHEMA_NAME}/{VOLUME_NAME}/{STUDENT_ID}/tp1"
CSV_PATH = f"{OUTPUT_ROOT}/admissions_csv"

if WRITE_ENABLED:
    classified.write.mode("overwrite").option("header", "true").csv(CSV_PATH)
    reloaded = spark.read.option("header", "true").option("inferSchema", "true").csv(
        CSV_PATH
    )
    assert reloaded.count() == classified.count()
    reloaded.printSchema()
    print("OK — écriture et relecture CSV.")
else:
    print("Repli en mémoire : aucune écriture demandée.")

print("TP1 corrigé terminé.")
