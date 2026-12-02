# Databricks notebook source
# MAGIC %md
# MAGIC # Workspace verification
# MAGIC
# MAGIC Run this notebook **before the first lab**. It creates no files or tables.

# COMMAND ----------

print("Spark version :", spark.version)
print("User:", spark.sql("SELECT current_user() AS user").first()["user"])

# COMMAND ----------

test_df = spark.range(10).selectExpr("id", "id * 2 AS double_id")
display(test_df)

# COMMAND ----------

assert test_df.count() == 10
assert test_df.selectExpr("sum(double_id) AS total").first()["total"] == 90
print("OK — PySpark, the DataFrame API, and display work.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Unity Catalog permissions
# MAGIC
# MAGIC Change these values if your instructor provided them. Keep
# MAGIC `WRITE_ENABLED = False` if no accessible volume is planned.

# COMMAND ----------

CATALOG_NAME = "workspace"
SCHEMA_NAME = "default"
VOLUME_NAME = "episen_tp"
STUDENT_ID = "etudiant_01"
WRITE_ENABLED = False

OUTPUT_ROOT = (
    f"/Volumes/{CATALOG_NAME}/{SCHEMA_NAME}/{VOLUME_NAME}/{STUDENT_ID}"
)
print("Planned write root:", OUTPUT_ROOT)

# COMMAND ----------

if WRITE_ENABLED:
    dbutils.fs.ls(f"/Volumes/{CATALOG_NAME}/{SCHEMA_NAME}/{VOLUME_NAME}")
    spark.range(1).write.mode("overwrite").parquet(f"{OUTPUT_ROOT}/workspace_check")
    assert spark.read.parquet(f"{OUTPUT_ROOT}/workspace_check").count() == 1
    print("OK — volume is writable.")
else:
    print("Fallback active: no write performed; in-memory exercises remain available.")
