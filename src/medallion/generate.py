"""Génération de données bancaires SYNTHÉTIQUES (aucune donnée réelle n'est utilisée).

Des défauts de qualité sont injectés volontairement (doublons, montants nuls ou
négatifs, libellés mal formatés) pour que la couche silver ait du travail réel.
"""
import pyspark.sql.functions as F
from pyspark.sql import Column, DataFrame, SparkSession

SEGMENTS = ["particulier", "professionnel", "entreprise", "banque_privee"]
COUNTRIES = ["FR", "BE", "DE", "ES", "IT"]
CATEGORIES = ["alimentation", "transport", "energie", "loisirs", "sante", "e-commerce", "voyage"]
CHANNELS = ["carte", "virement", "prelevement", "retrait"]
START_TS = 1767225600  # 2026-01-01 00:00:00 UTC
SECONDS_PER_YEAR = 365 * 86400


def _pick(values: list[str], seed: int) -> Column:
    """Choisit une valeur au hasard dans une liste (reproductible grâce à la graine)."""
    options = F.array(*[F.lit(v) for v in values])
    index = (F.floor(F.rand(seed) * len(values)) + 1).cast("int")
    return F.element_at(options, index)


def generate_customers(spark: SparkSession, n_customers: int = 50_000, seed: int = 1) -> DataFrame:
    days_since_opening = (F.rand(seed + 2) * 3650).cast("int")
    return spark.range(1, n_customers + 1).select(
        F.col("id").alias("customer_id"),
        _pick(SEGMENTS, seed).alias("segment"),
        _pick(COUNTRIES, seed + 1).alias("country"),
        F.date_sub(F.lit("2026-01-01").cast("date"), days_since_opening).alias("opened_on"),
    )


def generate_merchants(spark: SparkSession, n_merchants: int = 2_000, seed: int = 11) -> DataFrame:
    return spark.range(1, n_merchants + 1).select(
        F.col("id").alias("merchant_id"),
        F.concat(F.lit("Commercant "), F.col("id").cast("string")).alias("merchant_name"),
        _pick(CATEGORIES, seed).alias("category"),
    )


def generate_transactions(
    spark: SparkSession,
    n_rows: int,
    n_customers: int = 50_000,
    n_merchants: int = 2_000,
    seed: int = 42,
) -> DataFrame:
    event_seconds = F.lit(START_TS) + (F.rand(seed + 5) * SECONDS_PER_YEAR).cast("long")
    base = spark.range(n_rows).select(
        F.concat(F.lit("TX"), F.lpad(F.col("id").cast("string"), 10, "0")).alias("transaction_id"),
        (F.floor(F.rand(seed) * n_customers) + 1).cast("long").alias("customer_id"),
        (F.floor(F.rand(seed + 1) * n_merchants) + 1).cast("long").alias("merchant_id"),
        F.round(F.exp(F.randn(seed + 2) * 0.9 + 3.6), 2).alias("amount"),
        _pick(CHANNELS, seed + 3).alias("channel"),
        F.when(F.rand(seed + 4) < 0.97, "completed").otherwise("rejected").alias("status"),
        F.timestamp_seconds(event_seconds).alias("event_ts"),
    )

    defect = F.rand(seed + 6)
    messy_channel = F.concat(F.lit(" "), F.upper(F.col("channel")), F.lit(" "))
    dirty = base.select(
        "transaction_id",
        "customer_id",
        "merchant_id",
        F.when(defect < 0.005, F.lit(None).cast("double"))
        .when(defect < 0.008, -F.col("amount"))
        .otherwise(F.col("amount"))
        .alias("amount"),
        F.when(F.rand(seed + 7) < 0.02, messy_channel).otherwise(F.col("channel")).alias("channel"),
        "status",
        "event_ts",
    )

    duplicates = dirty.sample(fraction=0.01, seed=seed + 8)
    return dirty.unionByName(duplicates)
