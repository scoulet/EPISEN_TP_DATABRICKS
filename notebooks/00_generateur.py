# Databricks notebook source
# MAGIC %md
# MAGIC # Générateur commun — données hospitalières synthétiques
# MAGIC
# MAGIC Ce notebook ne lit aucun fichier externe. Il crée les données à la demande
# MAGIC avec des expressions Spark déterministes. Les anomalies sont intentionnelles
# MAGIC et identiques d'une exécution à l'autre.

# COMMAND ----------

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

PROFILES = {
    "tiny": 200,
    "small": 20_000,
    "medium": 500_000,
    "scale_demo": 7_000_000,
}


def profile_rows(profile: str = "small", rows: int | None = None) -> int:
    """Résout un nombre de lignes sans charger de données dans le driver."""
    if rows is not None:
        if rows < 1:
            raise ValueError("rows doit être positif")
        return rows
    if profile not in PROFILES:
        raise ValueError(f"profile doit être parmi {sorted(PROFILES)}")
    return PROFILES[profile]


def build_services(spark_session=spark) -> DataFrame:
    rows = [
        ("URG", "Urgences", "Urgence"),
        ("CAR", "Cardiologie", "Médecine"),
        ("PED", "Pédiatrie", "Médecine"),
        ("NEU", "Neurologie", "Médecine"),
        ("CHI", "Chirurgie", "Chirurgie"),
        ("MAT", "Maternité", "Maternité"),
        ("PSY", "Psychiatrie", "Psychiatrie"),
        ("RAD", "Radiologie", "Plateau technique"),
    ]
    schema = T.StructType(
        [
            T.StructField("service_code", T.StringType(), False),
            T.StructField("service_name", T.StringType(), False),
            T.StructField("service_family", T.StringType(), False),
        ]
    )
    return spark_session.createDataFrame(rows, schema)


def build_admissions(
    spark_session=spark,
    profile: str = "small",
    rows: int | None = None,
) -> DataFrame:
    """Génère un DataFrame d'admissions déterministe, défauts compris."""
    n_rows = profile_rows(profile, rows)
    services = ["URG", "CAR", "PED", "NEU", "CHI", "MAT", "PSY", "RAD"]
    service_expr = F.array(*[F.lit(value) for value in services])
    base = spark_session.range(n_rows).withColumnRenamed("id", "row_id")

    admissions = base.select(
        F.col("row_id"),
        F.concat(F.lit("ADM-"), F.lpad(F.col("row_id").cast("string"), 9, "0")).alias(
            "admission_id"
        ),
        F.concat(
            F.lit("PAT-SYN-"),
            F.lpad((F.col("row_id") * 7 + 11).mod(1000000).cast("string"), 7, "0"),
        ).alias("patient_token"),
        F.element_at(service_expr, (F.col("row_id").mod(8) + 1).cast("int")).alias(
            "service_code"
        ),
        F.date_format(
            F.date_add(F.to_date(F.lit("2024-01-01")), (F.col("row_id") * 17).mod(730)),
            "yyyy-MM-dd",
        ).alias("admission_date_raw"),
        F.date_format(
            F.date_add(
                F.to_date(F.lit("2024-01-01")),
                (F.col("row_id") * 17).mod(730) + 1 + F.col("row_id").mod(12),
            ),
            "yyyy-MM-dd",
        ).alias("discharge_date_raw"),
        (18 + F.col("row_id").mod(83)).cast("int").alias("age"),
        F.when(F.col("row_id").mod(3) == 0, "F").otherwise("M").alias("sex"),
        F.when(F.col("row_id").mod(4) == 0, "programme")
        .when(F.col("row_id").mod(4) == 1, "urgente")
        .when(F.col("row_id").mod(4) == 2, "URGENTE")
        .otherwise("transfert")
        .alias("admission_type_raw"),
    )

    anomalies = (
        admissions.withColumn(
            "service_code",
            F.when(F.col("row_id").isNull(), F.col("service_code"))
            .when((F.col("age") + F.col("row_id")).mod(103) == 0, F.lit(None))
            .when(F.col("row_id").mod(67) == 0, F.initcap(F.col("service_code")))
            .when(F.col("row_id").mod(79) == 0, F.lit("INCONNU"))
            .otherwise(F.col("service_code")),
        )
        .withColumn(
            "patient_token",
            F.when(F.col("row_id").mod(503) == 0, F.lit(None)).otherwise(
                F.col("patient_token")
            ),
        )
        .withColumn(
            "admission_date_raw",
            F.when(F.col("row_id").mod(211) == 0, F.lit("2026-31-02"))
            .when(F.col("row_id").mod(307) == 0, F.lit("2026-13-01"))
            .otherwise(F.col("admission_date_raw")),
        )
        .withColumn(
            "discharge_date_raw",
            F.when(
                F.col("row_id").mod(251) == 0,
                F.date_sub(F.to_date(F.col("admission_date_raw")), 2),
            )
            .otherwise(F.to_date(F.col("discharge_date_raw")))
            .cast("string"),
        )
        .drop("row_id")
    )

    if n_rows < 3:
        return anomalies

    duplicate_count = min(100, max(1, n_rows // 997))
    duplicates = anomalies.limit(duplicate_count)
    return anomalies.unionByName(duplicates)


print("Générateur prêt : build_admissions(profile='small' | 'scale_demo', rows=...)")
print(f"Profils disponibles : {PROFILES}")

# COMMAND ----------

def check_dataframe(df: DataFrame, name: str, expected_min_rows: int = 1) -> None:
    """Contrôle simple utilisable dans les trois TP."""
    if expected_min_rows > 0 and df.limit(expected_min_rows).count() != expected_min_rows:
        raise AssertionError(f"{name} contient trop peu de lignes")
    print(f"OK — {name} : contrôle de structure minimal réussi")


def check_columns(df: DataFrame, expected: set[str], name: str = "DataFrame") -> None:
    missing = expected.difference(df.columns)
    if missing:
        raise AssertionError(f"{name} : colonnes manquantes {sorted(missing)}")
    print(f"OK — {name} : colonnes attendues présentes")
