"""Point d'entrée : génération -> landing -> bronze -> silver -> gold (+ benchmark)."""
import argparse
import json
import time
from pathlib import Path

from medallion import bronze, generate, gold, silver
from medallion.benchmark import run_benchmark, write_report
from medallion.spark import get_spark


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Pipeline medallion PySpark")
    parser.add_argument("--rows", type=int, default=2_000_000)
    parser.add_argument("--customers", type=int, default=50_000)
    parser.add_argument("--merchants", type=int, default=2_000)
    parser.add_argument("--data-dir", default="data")
    parser.add_argument("--results-dir", default="results")
    parser.add_argument("--skip-benchmark", action="store_true")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    spark = get_spark()
    spark.sparkContext.setLogLevel("WARN")

    data = Path(args.data_dir)
    landing, bronze_dir = data / "landing", data / "bronze"
    silver_dir, gold_dir = data / "silver", data / "gold"
    metrics: dict = {"rows_requested": args.rows}
    timings: dict = {}
    pipeline_start = time.perf_counter()

    # 1. Landing : dépôt de fichiers CSV bruts (simule la réception de fichiers)
    start = time.perf_counter()
    sources = {
        "transactions": generate.generate_transactions(
            spark, args.rows, args.customers, args.merchants
        ),
        "customers": generate.generate_customers(spark, args.customers),
        "merchants": generate.generate_merchants(spark, args.merchants),
    }
    for name, df in sources.items():
        df.write.mode("overwrite").option("header", True).csv(str(landing / name))
    timings["landing"] = round(time.perf_counter() - start, 2)
    print(f"[landing] fichiers CSV écrits en {timings['landing']} s")

    # 2. Bronze : brut + métadonnées d'ingestion, en Parquet
    start = time.perf_counter()
    for name in sources:
        raw = bronze.read_landing_csv(spark, str(landing / name))
        with_meta = bronze.add_ingestion_metadata(raw, f"landing/{name}")
        with_meta.write.mode("overwrite").parquet(str(bronze_dir / name))
    bronze_tx = spark.read.parquet(str(bronze_dir / "transactions"))
    metrics["bronze_transactions"] = bronze_tx.count()
    distinct_ids = bronze_tx.dropDuplicates(["transaction_id"]).count()
    timings["bronze"] = round(time.perf_counter() - start, 2)
    print(f"[bronze] {metrics['bronze_transactions']} lignes en {timings['bronze']} s")

    # 3. Silver : nettoyage, typage, dédoublonnage ; transactions partitionnées par mois
    start = time.perf_counter()
    silver.clean_transactions(bronze_tx).write.mode("overwrite").partitionBy(
        "tx_month"
    ).parquet(str(silver_dir / "transactions"))
    silver.clean_customers(spark.read.parquet(str(bronze_dir / "customers"))).write.mode(
        "overwrite"
    ).parquet(str(silver_dir / "customers"))
    silver.clean_merchants(spark.read.parquet(str(bronze_dir / "merchants"))).write.mode(
        "overwrite"
    ).parquet(str(silver_dir / "merchants"))
    silver_tx = spark.read.parquet(str(silver_dir / "transactions"))
    metrics["silver_transactions"] = silver_tx.count()
    metrics["duplicates_removed"] = metrics["bronze_transactions"] - distinct_ids
    metrics["invalid_rejected"] = distinct_ids - metrics["silver_transactions"]
    timings["silver"] = round(time.perf_counter() - start, 2)
    print(
        f"[silver] {metrics['silver_transactions']} lignes valides, "
        f"{metrics['duplicates_removed']} doublons et "
        f"{metrics['invalid_rejected']} lignes invalides écartés ({timings['silver']} s)"
    )

    # 4. Gold : tables métier
    start = time.perf_counter()
    enriched = gold.enrich(
        silver_tx,
        spark.read.parquet(str(silver_dir / "customers")),
        spark.read.parquet(str(silver_dir / "merchants")),
    )
    tables = {
        "daily_kpis": gold.daily_kpis(enriched),
        "category_monthly": gold.category_monthly(enriched),
        "customer_360": gold.customer_360(enriched),
    }
    for name, df in tables.items():
        df.write.mode("overwrite").parquet(str(gold_dir / name))
        metrics[f"gold_{name}_rows"] = spark.read.parquet(str(gold_dir / name)).count()
    timings["gold"] = round(time.perf_counter() - start, 2)
    timings["total"] = round(time.perf_counter() - pipeline_start, 2)
    print(f"[gold] 3 tables écrites en {timings['gold']} s")
    metrics["timings_s"] = timings

    # 5. Benchmark (optionnel)
    if not args.skip_benchmark:
        print("[benchmark] requête naïve puis optimisée...")
        result = run_benchmark(
            spark,
            str(silver_dir / "transactions"),
            str(silver_dir / "customers"),
            str(silver_dir / "merchants"),
        )
        metrics["benchmark"] = result
        write_report(result, Path("docs") / "benchmark.md")
        print(
            f"[benchmark] naïve {result['naive_s']} s, optimisée {result['optimized_s']} s "
            f"(x{result['speedup']})"
        )

    results = Path(args.results_dir)
    results.mkdir(parents=True, exist_ok=True)
    (results / "metrics.json").write_text(json.dumps(metrics, indent=2), encoding="utf-8")
    print(f"[fin] pipeline complet en {timings['total']} s -> {results / 'metrics.json'}")
    spark.stop()


if __name__ == "__main__":
    main()
