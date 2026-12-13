"""Couche gold : tables métier prêtes pour la restitution (BI, pilotage)."""
import pyspark.sql.functions as F
from pyspark.sql import DataFrame, Window


def enrich(tx: DataFrame, customers: DataFrame, merchants: DataFrame) -> DataFrame:
    """Ajoute segment client et catégorie commerçant (dimensions petites -> broadcast)."""
    dim_customers = customers.select("customer_id", "segment", "country")
    dim_merchants = merchants.select("merchant_id", "category")
    return (
        tx.join(F.broadcast(dim_customers), "customer_id", "left")
        .join(F.broadcast(dim_merchants), "merchant_id", "left")
        .withColumn("segment", F.coalesce(F.col("segment"), F.lit("inconnu")))
        .withColumn("category", F.coalesce(F.col("category"), F.lit("inconnue")))
    )


def daily_kpis(enriched: DataFrame) -> DataFrame:
    return (
        enriched.filter(F.col("status") == "completed")
        .groupBy("tx_date", "segment")
        .agg(
            F.count("*").alias("nb_transactions"),
            F.sum("amount").alias("total_amount"),
            F.round(F.avg("amount"), 2).alias("avg_amount"),
            F.countDistinct("customer_id").alias("nb_customers"),
        )
    )


def category_monthly(enriched: DataFrame) -> DataFrame:
    monthly = (
        enriched.filter(F.col("status") == "completed")
        .groupBy("tx_month", "category")
        .agg(F.count("*").alias("nb_transactions"), F.sum("amount").alias("total_amount"))
    )
    month_total = F.sum("total_amount").over(Window.partitionBy("tx_month"))
    return monthly.withColumn("share_pct", F.round(F.col("total_amount") / month_total * 100, 2))


def customer_360(enriched: DataFrame) -> DataFrame:
    per_customer = (
        enriched.filter(F.col("status") == "completed")
        .groupBy("customer_id", "segment")
        .agg(
            F.count("*").alias("nb_transactions"),
            F.sum("amount").alias("total_amount"),
            F.max("tx_date").alias("last_tx_date"),
            F.countDistinct("category").alias("nb_categories"),
        )
    )
    by_segment = Window.partitionBy("segment").orderBy(F.col("total_amount").desc())
    return (
        per_customer.withColumn("rank_in_segment", F.dense_rank().over(by_segment))
        .withColumn("pct_rank", F.percent_rank().over(by_segment))
        .withColumn("is_high_value", F.col("pct_rank") < 0.01)
        .drop("pct_rank")
    )
