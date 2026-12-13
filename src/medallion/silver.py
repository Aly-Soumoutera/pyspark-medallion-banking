"""Couche silver : typage, normalisation, rejet des lignes invalides, dédoublonnage.

try_cast est utilisé plutôt que cast : une valeur invalide devient NULL au lieu de
faire échouer le job, y compris quand le mode ANSI est actif (Databricks serverless).
"""
import pyspark.sql.functions as F
from pyspark.sql import Column, DataFrame

VALID_CHANNELS = ["carte", "virement", "prelevement", "retrait"]


def _try_cast(column: str, sql_type: str) -> Column:
    return F.expr(f"try_cast(`{column}` AS {sql_type})")


def clean_transactions(df: DataFrame) -> DataFrame:
    typed = df.select(
        F.trim(F.col("transaction_id")).alias("transaction_id"),
        _try_cast("customer_id", "BIGINT").alias("customer_id"),
        _try_cast("merchant_id", "BIGINT").alias("merchant_id"),
        _try_cast("amount", "DECIMAL(14,2)").alias("amount"),
        F.lower(F.trim(F.col("channel"))).alias("channel"),
        F.lower(F.trim(F.col("status"))).alias("status"),
        _try_cast("event_ts", "TIMESTAMP").alias("event_ts"),
    )
    valid = typed.filter(
        F.col("transaction_id").isNotNull()
        & F.col("customer_id").isNotNull()
        & F.col("merchant_id").isNotNull()
        & F.col("amount").isNotNull()
        & (F.col("amount") > 0)
        & F.col("event_ts").isNotNull()
        & F.col("channel").isin(VALID_CHANNELS)
    )
    return (
        valid.dropDuplicates(["transaction_id"])
        .withColumn("tx_date", F.to_date("event_ts"))
        .withColumn("tx_month", F.date_format("event_ts", "yyyy-MM"))
    )


def clean_customers(df: DataFrame) -> DataFrame:
    return (
        df.select(
            _try_cast("customer_id", "BIGINT").alias("customer_id"),
            F.lower(F.trim(F.col("segment"))).alias("segment"),
            F.upper(F.trim(F.col("country"))).alias("country"),
            _try_cast("opened_on", "DATE").alias("opened_on"),
        )
        .filter(F.col("customer_id").isNotNull())
        .dropDuplicates(["customer_id"])
    )


def clean_merchants(df: DataFrame) -> DataFrame:
    return (
        df.select(
            _try_cast("merchant_id", "BIGINT").alias("merchant_id"),
            F.trim(F.col("merchant_name")).alias("merchant_name"),
            F.lower(F.trim(F.col("category"))).alias("category"),
        )
        .filter(F.col("merchant_id").isNotNull())
        .dropDuplicates(["merchant_id"])
    )
