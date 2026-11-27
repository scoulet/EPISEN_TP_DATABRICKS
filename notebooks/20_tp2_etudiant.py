# Databricks notebook source
# MAGIC %md
# MAGIC # TP2 — Transformer des données à grande échelle
# MAGIC
# MAGIC **Durée : 3 h — données synthétiques.**
# MAGIC
# MAGIC Nous allons rendre les admissions exploitables : typer les dates, traiter les
# MAGIC valeurs absentes, éliminer les doublons, joindre le référentiel puis agréger.
# MAGIC Chaque rejet devra rester explicable.

# COMMAND ----------

# MAGIC %run ./00_generateur

# COMMAND ----------

from pyspark.sql import Window
from pyspark.sql import functions as F

raw_admissions = build_admissions(profile="small")
services = build_services()
print("Lignes brutes :", raw_admissions.count())
display(raw_admissions.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Mesurer avant de nettoyer — 20 min
# MAGIC
# MAGIC Une règle métier utile doit être quantifiée avant d'être appliquée. Sinon,
# MAGIC on risque de masquer une erreur d'ingestion au lieu de la corriger.

# COMMAND ----------

raw_quality = raw_admissions.select(
    F.count("*").alias("rows"),
    F.count_distinct("admission_id").alias("distinct_admissions"),
    F.sum(F.col("patient_token").isNull().cast("int")).alias("missing_patients"),
    F.sum(F.col("service_code").isNull().cast("int")).alias("missing_services"),
)
display(raw_quality)

# COMMAND ----------

# TODO 1 — comptez les lignes portant un type d'admission « programme » ou
# « PROGRAMME » grâce à lower().
inconsistent_case_count = 0
print("Cas à normaliser :", inconsistent_case_count)

# COMMAND ----------

assert inconsistent_case_count > 0
print("OK — le défaut de casse a été mesuré.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Typage et valeurs nulles — 35 min
# MAGIC
# MAGIC Une date reçue comme texte peut être invalide. Le typage doit donc créer une
# MAGIC valeur nulle contrôlée, puis une règle doit décider si la ligne est rejetée.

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

# TODO 2 — comptez les dates d'admission devenues NULL.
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
print("OK — colonnes typées et invalides visibles.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Dédupliquer — 25 min
# MAGIC
# MAGIC Deux lignes avec le même `admission_id` peuvent doubler un indicateur. On
# MAGIC attribue un rang par identifiant puis on conserve un seul exemplaire. Ici les
# MAGIC doublons sont exacts ; une vraie règle de sélection doit être documentée.

# COMMAND ----------

# TODO 3 — définissez une fenêtre par admission_id, triée par admission_date_raw,
# puis gardez row_number == 1 dans deduplicated.
deduplicated = typed  # TODO

# COMMAND ----------

assert deduplicated.count() == deduplicated.select("admission_id").distinct().count()
print("OK — admission_id est unique après déduplication.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Joindre le référentiel — 30 min
# MAGIC
# MAGIC Une jointure interne exclut les codes inconnus. Nous faisons d'abord une
# MAGIC jointure gauche pour **observer** les admissions qui n'ont pas de service.

# COMMAND ----------

enriched = deduplicated.alias("a").join(
    services.alias("s"),
    F.col("a.service_code_normalized") == F.col("s.service_code"),
    "left",
).select("a.*", "s.service_name", "s.service_family")

# TODO 4 — comptez les lignes où service_name est null.
unknown_service_count = 0
print("Admissions avec service inconnu :", unknown_service_count)
display(enriched.filter(F.col("service_name").isNull()).limit(10))

# COMMAND ----------

assert "service_name" in enriched.columns
assert unknown_service_count > 0
print("OK — la jointure a conservé les rejets potentiels visibles.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Séparer valides et rejets — 25 min
# MAGIC
# MAGIC Une ligne valide doit avoir un identifiant patient, un service connu et des
# MAGIC dates cohérentes. Les rejets sont conservés pour être corrigés ; ils ne sont
# MAGIC pas effacés silencieusement.

# COMMAND ----------

valid_rule = (
    F.col("patient_token").isNotNull()
    & F.col("admission_date").isNotNull()
    & F.col("discharge_date").isNotNull()
    & (F.col("discharge_date") >= F.col("admission_date"))
    & F.col("service_name").isNotNull()
)

# TODO 5 — créez valid_admissions en appliquant valid_rule.
# Créez rejected_admissions comme son complément logique, en gérant les NULL.
valid_admissions = enriched  # TODO
rejected_admissions = enriched  # TODO

print("Valides :", valid_admissions.count())
print("Rejets :", rejected_admissions.count())
assert valid_admissions.count() + rejected_admissions.count() == enriched.count()
print("OK — aucune ligne perdue entre valides et rejets.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Agréger — 20 min
# MAGIC
# MAGIC Les agrégations rapprochent les données d'un usage métier. Ici, nous calculons
# MAGIC le volume par service et la durée moyenne de séjour.

# COMMAND ----------

# TODO 6 — groupez par service_code_normalized et service_name.
# Calculez n avec count(*) et average_stay_days avec datediff puis avg, arrondi à 1.
service_metrics = valid_admissions  # TODO
display(service_metrics.orderBy(F.desc("n")))

# COMMAND ----------

check_columns(service_metrics, {"service_code_normalized", "service_name", "n", "average_stay_days"})
assert service_metrics.count() > 0
print("OK — métriques agrégées.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Partitionnement et formats — 25 min
# MAGIC
# MAGIC `repartition` organise un calcul en partitions mémoire. `partitionBy` peut
# MAGIC organiser des fichiers sur disque. Ce n'est pas la même opération. Ne
# MAGIC concluez pas qu'un format est plus rapide sans mesurer votre charge réelle.

# COMMAND ----------

repartitioned = valid_admissions.repartition(4, "service_code_normalized")
print("Partitions logiques :", repartitioned.rdd.getNumPartitions())
repartitioned.groupBy("service_code_normalized").count().explain()

CATALOG_NAME = "workspace"
SCHEMA_NAME = "default"
VOLUME_NAME = "episen_tp"
STUDENT_ID = "etudiant_01"
WRITE_ENABLED = False
OUTPUT_ROOT = f"/Volumes/{CATALOG_NAME}/{SCHEMA_NAME}/{VOLUME_NAME}/{STUDENT_ID}/tp2"

# COMMAND ----------

if WRITE_ENABLED:
    # TODO 7 — écrivez CSV puis Parquet dans les chemins ci-dessous.
    csv_path = f"{OUTPUT_ROOT}/admissions_csv"
    parquet_path = f"{OUTPUT_ROOT}/admissions_parquet"
    # Écrivez valid_admissions dans les deux formats.
    csv_read = spark.read.option("header", "true").csv(csv_path)
    parquet_read = spark.read.parquet(parquet_path)
    print("Schémas CSV :\n", csv_read.schema.simpleString())
    print("Schémas Parquet :\n", parquet_read.schema.simpleString())
else:
    print("Comparaison pratique désactivée : observe le schéma et les colonnes typées en mémoire.")
    print("CSV stocke chaque valeur comme texte ; Parquet conserve un schéma et les types.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Bilan — 10 min
# MAGIC
# MAGIC Décrivez : une valeur à rejet, une normalisation, une jointure à gauche,
# MAGIC l'utilité de conserver les rejets et la différence entre partition mémoire et
# MAGIC fichier.
