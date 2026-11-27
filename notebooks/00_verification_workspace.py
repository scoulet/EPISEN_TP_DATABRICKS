# Databricks notebook source
# MAGIC %md
# MAGIC # Vérification du workspace
# MAGIC
# MAGIC Exécutez ce notebook **avant le premier TP**. Il ne crée ni fichier ni table.

# COMMAND ----------

print("Spark version :", spark.version)
print("Utilisateur :", spark.sql("SELECT current_user() AS user").first()["user"])

# COMMAND ----------

test_df = spark.range(10).selectExpr("id", "id * 2 AS double_id")
display(test_df)

# COMMAND ----------

assert test_df.count() == 10
assert test_df.selectExpr("sum(double_id) AS total").first()["total"] == 90
print("OK — PySpark, DataFrame API et affichage fonctionnent.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Droits Unity Catalog
# MAGIC
# MAGIC Modifiez ces valeurs si l'enseignant vous en a fourni. Laissez
# MAGIC `WRITE_ENABLED = False` si aucun volume accessible n'est prévu.

# COMMAND ----------

CATALOG_NAME = "workspace"
SCHEMA_NAME = "default"
VOLUME_NAME = "episen_tp"
STUDENT_ID = "etudiant_01"
WRITE_ENABLED = False

OUTPUT_ROOT = (
    f"/Volumes/{CATALOG_NAME}/{SCHEMA_NAME}/{VOLUME_NAME}/{STUDENT_ID}"
)
print("Racine d'écriture prévue :", OUTPUT_ROOT)

# COMMAND ----------

if WRITE_ENABLED:
    dbutils.fs.ls(f"/Volumes/{CATALOG_NAME}/{SCHEMA_NAME}/{VOLUME_NAME}")
    spark.range(1).write.mode("overwrite").parquet(f"{OUTPUT_ROOT}/workspace_check")
    assert spark.read.parquet(f"{OUTPUT_ROOT}/workspace_check").count() == 1
    print("OK — volume accessible en écriture.")
else:
    print("Repli actif : aucune écriture réalisée ; les exercices en mémoire restent disponibles.")
