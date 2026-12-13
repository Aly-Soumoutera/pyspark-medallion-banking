"""Benchmark : la même requête métier en version naïve puis optimisée."""
import time
from pathlib import Path

import pyspark.sql.functions as F
from pyspark.sql import DataFrame, SparkSession

NAIVE_CONF = {
    "spark.sql.adaptive.enabled": "false",
    "spark.sql.autoBroadcastJoinThreshold": "-1",
    "spark.sql.shuffle.partitions": "200",
}
OPTIMIZED_CONF = {
    "spark.sql.adaptive.enabled": "true",
    "spark.sql.autoBroadcastJoinThreshold": "10485760",
    "spark.sql.shuffle.partitions": "8",
}


def _apply(spark: SparkSession, conf: dict[str, str]) -> None:
    for key, value in conf.items():
        spark.conf.set(key, value)


def _best_time(df: DataFrame, runs: int) -> float:
    """Exécute la requête sans rien écrire (format noop) et garde le meilleur temps."""
    best = float("inf")
    for _ in range(runs):
        start = time.perf_counter()
        df.write.format("noop").mode("overwrite").save()
        best = min(best, time.perf_counter() - start)
    return best


def naive_query(spark, tx_path, customers_path, merchants_path, month) -> DataFrame:
    tx = spark.read.parquet(tx_path)
    customers = spark.read.parquet(customers_path)
    merchants = spark.read.parquet(merchants_path)
    return (
        tx.join(customers, "customer_id")
        .join(merchants, "merchant_id")
        .filter(F.date_format("event_ts", "yyyy-MM") == month)
        .filter(F.col("status") == "completed")
        .groupBy("category", "segment")
        .agg(F.sum("amount").alias("total_amount"), F.count("*").alias("nb_transactions"))
    )


def optimized_query(spark, tx_path, customers_path, merchants_path, month) -> DataFrame:
    tx = (
        spark.read.parquet(tx_path)
        .filter(F.col("tx_month") == month)
        .filter(F.col("status") == "completed")
        .select("customer_id", "merchant_id", "amount")
    )
    customers = spark.read.parquet(customers_path).select("customer_id", "segment")
    merchants = spark.read.parquet(merchants_path).select("merchant_id", "category")
    return (
        tx.join(F.broadcast(customers), "customer_id")
        .join(F.broadcast(merchants), "merchant_id")
        .groupBy("category", "segment")
        .agg(F.sum("amount").alias("total_amount"), F.count("*").alias("nb_transactions"))
    )


def run_benchmark(
    spark: SparkSession,
    tx_path: str,
    customers_path: str,
    merchants_path: str,
    month: str = "2026-03",
    runs: int = 2,
) -> dict:
    silver_rows = spark.read.parquet(tx_path).count()
    paths = (tx_path, customers_path, merchants_path, month)

    _apply(spark, NAIVE_CONF)
    naive_s = _best_time(naive_query(spark, *paths), runs)

    _apply(spark, OPTIMIZED_CONF)
    optimized_s = _best_time(optimized_query(spark, *paths), runs)

    speedup = round(naive_s / optimized_s, 1) if optimized_s > 0 else None
    return {
        "month": month,
        "silver_rows": silver_rows,
        "runs": runs,
        "naive_s": round(naive_s, 2),
        "optimized_s": round(optimized_s, 2),
        "speedup": speedup,
    }


def write_report(result: dict, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    rows = f"{result['silver_rows']:,}".replace(",", " ")
    lines = [
        "# Benchmark : requête naïve vs optimisée",
        "",
        f"Requête métier : chiffre d'affaires de {result['month']} par catégorie et segment",
        f"(jointure transactions x clients x commerçants, {rows} transactions en silver).",
        f"Chaque version est exécutée {result['runs']} fois ; le meilleur temps est retenu.",
        "",
        "| Version | Durée | Réglages |",
        "|---|---|---|",
        f"| Naïve | {result['naive_s']:.2f} s | AQE désactivé, pas de broadcast, "
        "200 partitions de shuffle, filtre sur une colonne calculée |",
        f"| Optimisée | {result['optimized_s']:.2f} s | AQE, broadcast des dimensions, "
        "8 partitions, filtre sur la colonne de partition, colonnes utiles seulement |",
        "",
        f"**Gain : x{result['speedup']}**",
        "",
        "## Pourquoi c'est plus rapide",
        "- **Partition pruning** : le filtre porte sur `tx_month`, la colonne de partition.",
        "  Spark ne lit que le dossier du mois demandé au lieu de toute l'année.",
        "- **Broadcast join** : les tables clients et commerçants sont petites.",
        "  Elles sont copiées sur chaque exécuteur, ce qui évite de redistribuer",
        "  les millions de transactions (shuffle).",
        "- **Column pruning** : seules les colonnes nécessaires sont lues dans le Parquet.",
        "- **Partitions de shuffle adaptées** au volume (8 au lieu de 200 en local).",
        "",
        "Mesures réalisées en local (Docker, Spark en mode local) : les valeurs absolues",
        "dépendent de la machine, c'est le rapport entre les deux versions qui compte.",
    ]
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
