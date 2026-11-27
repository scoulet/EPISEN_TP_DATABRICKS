# Databricks notebook source
# MAGIC %md
# MAGIC # TP3 — Construire un mini Data Lakehouse
# MAGIC
# MAGIC **Durée : 3 h — données synthétiques.**
# MAGIC
# MAGIC Nous allons matérialiser trois couches logiques :
# MAGIC
# MAGIC - **Bronze** : copie fidèle de l'ingestion ;
# MAGIC - **Silver** : données nettoyées et contrôlées ;
# MAGIC - **Gold** : données prêtes pour un indicateur.
# MAGIC
# MAGIC Les couches décrivent d'abord des responsabilités. Elles peuvent devenir des
# MAGIC chemins ou des tables différents si le stockage le permet.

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
# MAGIC Unity Catalog sert à gouverner les chemins du volume. Avec les permissions
# MAGIC minimales, nous pouvons exécuter le pipeline en DataFrames mémoire ; nous
# MAGIC n'appellerons toutefois pas cela une démonstration Delta.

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
print("Racine :", OUTPUT_ROOT)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Bronze — conserver l'ingestion — 25 min
# MAGIC
# MAGIC Bronze garde une trace aussi fidèle que possible, y compris des défauts.
# MAGIC Ajouter une date d'ingestion est une transformation de traçabilité, pas un
# MAGIC nettoyage du contenu.

# COMMAND ----------

# TODO 1 — ajoutez ingested_at avec current_timestamp() dans bronze_df.
bronze_df = raw  # TODO
check_columns(bronze_df, {"admission_id", "admission_date_raw", "ingested_at"})
display(bronze_df.limit(10))

# COMMAND ----------

if WRITE_ENABLED:
    bronze_df.write.format("delta").mode("overwrite").save(BRONZE_PATH)
    assert spark.read.format("delta").load(BRONZE_PATH).count() == bronze_df.count()
    print("OK — Bronze Delta écrite.")
else:
    print("Bronze conservée en mémoire pour ce TP ; pas de persistance Delta.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Silver — nettoyer et documenter — 35 min
# MAGIC
# MAGIC Silver n'est pas un « meilleur Bronze » vague. Elle applique ici des contrats
# MAGIC explicites : typage, unicité, service connu, patient présent et dates valides.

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

# TODO 2 — ajoutez quality_status ("valid" ou "rejected") puis séparez silver_df
# et rejected_df. Ajoutez review_status="pending" à silver_df : la colonne doit
# exister avant l'écriture Delta. L'objectif est de conserver deux populations.
with_quality = joined  # TODO
silver_df = with_quality  # TODO
rejected_df = with_quality  # TODO

# COMMAND ----------

assert silver_df.count() + rejected_df.count() == deduplicated.count()
assert silver_df.filter(F.col("quality_status") != "valid").count() == 0
assert rejected_df.filter(F.col("quality_status") != "rejected").count() == 0
print("OK — validités séparées sans perte.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Gold — exposer un indicateur — 25 min
# MAGIC
# MAGIC Gold ne recopie pas Silver : elle réduit la granularité pour répondre à une
# MAGIC question. Ici : combien d'admissions par mois et service, avec durée moyenne ?

# COMMAND ----------

# TODO 3 — utilisez silver_df pour créer admission_month au format yyyy-MM,
# puis groupez par admission_month, service_code_normalized et service_name.
# Nommez les métriques admissions et average_stay_days.
gold_df = silver_df  # TODO
display(gold_df.orderBy("admission_month", "service_name").limit(20))

# COMMAND ----------

check_columns(
    gold_df,
    {"admission_month", "service_code_normalized", "service_name", "admissions", "average_stay_days"},
)
assert gold_df.count() > 0
print("OK — couche Gold agrégée.")

# COMMAND ----------

if WRITE_ENABLED:
    silver_df.write.format("delta").mode("overwrite").save(SILVER_PATH)
    gold_df.write.format("delta").mode("overwrite").save(GOLD_PATH)
    assert spark.read.format("delta").load(SILVER_PATH).count() == silver_df.count()
    assert spark.read.format("delta").load(GOLD_PATH).count() == gold_df.count()
    print("OK — Silver et Gold persistées en Delta.")
else:
    print("Silver et Gold disponibles en mémoire uniquement.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Mise à jour et historique Delta — 25 min
# MAGIC
# MAGIC Delta enregistre des versions de fichiers et un journal des transactions.
# MAGIC Nous mettons à jour une ligne précise et observons l'historique. Cela illustre
# MAGIC une transaction et sa traçabilité, pas toutes les propriétés ACID.

# COMMAND ----------

if WRITE_ENABLED:
    from delta.tables import DeltaTable

    first_id = silver_df.select("admission_id").first()["admission_id"]
    table = DeltaTable.forPath(spark, SILVER_PATH)
    # TODO 4 — mettez à jour first_id vers "reviewed" avec DeltaTable.update.
    table.update(
        condition=F.col("admission_id") == first_id,
        set={"review_status": F.lit("reviewed")},
    )
    display(table.history(2).select("version", "timestamp", "operation", "operationParameters"))
    updated = spark.read.format("delta").load(SILVER_PATH).filter(
        F.col("admission_id") == first_id
    )
    assert updated.first()["review_status"] == "reviewed"
    print("OK — mise à jour visible et historique Delta disponible.")
else:
    print("Démonstration Delta non exécutée : permissions ou volume non disponibles.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Qualité et confidentialité — 35 min
# MAGIC
# MAGIC Une donnée synthétique évite les risques d'un jeu patient réel, mais les
# MAGIC règles restent proches d'un contexte sensible : minimiser les colonnes,
# MAGIC contrôler les identifiants et limiter les exports.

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

# TODO 5 — construisez patient_h anonymisé avec sha2. Conservez uniquement
# admission_id, admission_date, service_code_normalized et patient_h.
# Important : ce hachage pédagogique n'est pas une anonymisation.
gold_safe = silver_df  # TODO
check_columns(
    gold_safe,
    {"admission_id", "admission_date", "service_code_normalized", "patient_h"},
)
assert "patient_token" not in gold_safe.columns
assert gold_safe.filter(F.col("patient_h").isNull()).count() == 0
print("OK — identifiant direct absent du résultat.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Bilan — 20 min
# MAGIC
# MAGIC 1. Quelles responsabilités attribuez-vous à chaque couche ?
# MAGIC 2. Pourquoi les rejets sont-ils conservés ?
# MAGIC 3. Quelle preuve obtenez-vous de l'historique Delta ici ?
# MAGIC 4. Pourquoi la pseudonymisation n'est-elle pas une anonymisation ?
# MAGIC 5. Quelles autorisations supplémentaires faudrait-il en production ?
