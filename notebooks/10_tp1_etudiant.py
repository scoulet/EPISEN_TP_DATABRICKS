# Databricks notebook source
# MAGIC %md
# MAGIC # TP1 — Découvrir Databricks et PySpark
# MAGIC
# MAGIC **Durée : 3 h — données 100 % synthétiques.**
# MAGIC
# MAGIC À la fin de cette séance, vous saurez naviguer dans un notebook, décrire un
# MAGIC DataFrame, effectuer des actions simples et comprendre pourquoi Spark ne
# MAGIC travaille pas comme une liste Python classique.
# MAGIC
# MAGIC Exécutez les cellules dans l'ordre avec `Maj+Entrée`. Une erreur donnée par un
# MAGIC contrôle est attendue tant qu'un `TODO` n'est pas résolu.

# COMMAND ----------

# MAGIC %run ./00_generateur

# COMMAND ----------

# MAGIC %md
# MAGIC ## 0. Prise en main — 15 min
# MAGIC
# MAGIC Un **notebook** organise du texte, du code et des résultats. Une cellule `md`
# MAGIC explique une décision ; une cellule de code demande une action à Spark.
# MAGIC
# MAGIC Vérifiez le compute attaché, puis exécutez les deux lignes suivantes.

# COMMAND ----------

print("Version Spark :", spark.version)
print("Notebook Databricks actif.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Premier DataFrame — 30 min
# MAGIC
# MAGIC Un **DataFrame** est une table distribuée : il possède des colonnes nommées,
# MAGIC des types et un plan d'exécution. Il ne faut pas le confondre avec une copie
# MAGIC Python complète des données.

# COMMAND ----------

discovery = spark.createDataFrame(
    [
        ("SVC-URG", "Urgences", 12),
        ("SVC-CAR", "Cardiologie", 18),
        ("SVC-PED", "Pédiatrie", 9),
    ],
    ["service_id", "service_name", "beds"],
)

print("Colonnes :", discovery.columns)
discovery.printSchema()
display(discovery)

# COMMAND ----------

# TODO 1 — créez un filtre qui ne garde que les services avec plus de 10 lits.
# Pourquoi ? Éviter de transférer plus de lignes que nécessaire dès qu'une règle
# est connue.
large_services = discovery  # Remplacez cette valeur par un filtre.
display(large_services)

# COMMAND ----------

# Auto-contrôle 1
assert set(large_services.select("service_id").rdd.flatMap(lambda x: x).collect()) == {
    "SVC-CAR",
    "SVC-URG",
}, "Le filtre sur beds n'est pas encore correct."
print("OK — filtre de services.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Charger le fil rouge — 25 min
# MAGIC
# MAGIC Le générateur crée uniquement des identifiants fictifs. Il renvoie une
# MAGIC opération **lazy** : aucune ligne n'est matérialisée tant qu'une action
# MAGIC comme `count`, `show` ou une écriture n'est demandée.

# COMMAND ----------

admissions = build_admissions(profile="small")
services = build_services()

print("Exemples de colonnes :", admissions.columns)
admissions.printSchema()
display(admissions.limit(10))

# COMMAND ----------

# TODO 2 — comptez les lignes. Interrogez aussi le plan physique avec explain().
# Pour cette taille, count() est une action rapide et utile pour confirmer le jeu.
admission_count = 0
print("Nombre de lignes :", admission_count)
# TODO 2bis — appelez admissions.explain() sur la ligne suivante.

# COMMAND ----------

assert admission_count > PROFILES["small"], "Incluez aussi les doublons dans count()."
assert "patient_token" in admissions.columns
print("OK — admissions générées et compteur cohérent.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Sélectionner et filtrer — 35 min
# MAGIC
# MAGIC `select` limite les colonnes ; `filter` limite les lignes. Ces opérations
# MAGIC permettent de réduire progressivement les données utiles, sans modifier la
# MAGIC source initiale.

# COMMAND ----------

from pyspark.sql import functions as F

# TODO 3 — gardez les colonnes admission_id, patient_token, service_code et age,
# puis ne conservez que les âges strictement inférieurs à 30.
young_admissions = admissions  # TODO
display(young_admissions.limit(10))

# COMMAND ----------

check_columns(
    young_admissions,
    {"admission_id", "patient_token", "service_code", "age"},
    "Sélection des jeunes patients fictifs",
)
assert young_admissions.filter(F.col("age") >= 30).limit(1).count() == 0
print("OK — sélection et filtre.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Ajouter une information — 25 min
# MAGIC
# MAGIC `withColumn` ne « modifie » pas le DataFrame d'origine : il crée un nouveau
# MAGIC plan enrichi. Une opération explicite est plus facile à vérifier qu'une
# MAGIC transformation implicite.

# COMMAND ----------

# TODO 4 — ajoutez age_group = "mineur" si age < 18, sinon "adulte".
# Cet exercice sert uniquement à préparer un futur indicateur agrégé.
classified = admissions  # TODO
display(classified.select("admission_id", "age", "age_group").limit(10))

# COMMAND ----------

assert "age_group" in classified.columns
assert classified.filter(F.col("age") < 18).filter(F.col("age_group") != "mineur").count() == 0
print("OK — catégorie d'âge.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Sauvegarder puis relire — 30 min
# MAGIC
# MAGIC CSV est facile à ouvrir mais conserve des limites. La relecture est
# MAGIC importante : une écriture réussie ne garantit pas encore que le schéma lu est
# MAGIC celui attendu.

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
    # TODO 5 — écrivez classified en CSV avec en-tête et mode overwrite.
    # TODO 5bis — relisez le fichier dans reloaded.
    reloaded = None
    print(reloaded.printSchema())
    assert reloaded.count() == classified.count()
    print("OK — écriture et relecture CSV.")
else:
    print("Écriture ignorée : le prérequis est un volume Unity Catalog accessible.")
    print("À présenter oralement : inférence des types, schéma CSV et caractères séparateurs.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Défi, vérification et bilan — 20 min
# MAGIC
# MAGIC 1. Affichez les cinq services les plus fréquents **sans convertir tout le
# MAGIC DataFrame en liste Python**.
# MAGIC 2. Expliquez la différence entre transformation et action.
# MAGIC 3. Citez une information que le CSV ne conserve pas aussi bien qu'un format
# MAGIC typé.

# COMMAND ----------

# TODO 6 — calculez un DataFrame service_counts avec les colonnes service_code et n.
service_counts = admissions  # TODO
display(service_counts.orderBy(F.desc("n")).limit(5))

# COMMAND ----------

check_columns(service_counts, {"service_code", "n"})
assert service_counts.count() > 1
print("OK — agrégation par service.")
print("Bilan : vos données ont transité de la génération au filtrage, sans collecte globale.")
