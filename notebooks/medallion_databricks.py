# Databricks notebook source
# MAGIC %md
# MAGIC # Pipeline medallion sur Databricks
# MAGIC Même code que la version locale (`src/medallion`), exécuté sur Databricks.
# MAGIC Les données sont **synthétiques** et écrites en tables Delta dans `<catalog>.<schema>`.

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "medallion")
dbutils.widgets.text("rows", "1000000")

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
rows = int(dbutils.widgets.get("rows"))
target = f"{catalog}.{schema}"

# COMMAND ----------

import os
import sys

sys.path.insert(0, os.path.abspath("../src"))

from medallion import bronze, generate, gold, silver  # noqa: E402

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {target}")


def save(df, name, partition_by=None):
    writer = df.write.mode("overwrite").option("overwriteSchema", "true")
    if partition_by:
        writer = writer.partitionBy(partition_by)
    writer.saveAsTable(f"{target}.{name}")
    print(f"{target}.{name} : {spark.table(f'{target}.{name}').count()} lignes")

# COMMAND ----------

# MAGIC %md ## Bronze

# COMMAND ----------

save(bronze.add_ingestion_metadata(generate.generate_transactions(spark, rows), "generator"),
     "bronze_transactions")
save(bronze.add_ingestion_metadata(generate.generate_customers(spark), "generator"),
     "bronze_customers")
save(bronze.add_ingestion_metadata(generate.generate_merchants(spark), "generator"),
     "bronze_merchants")

# COMMAND ----------

# MAGIC %md ## Silver

# COMMAND ----------

save(silver.clean_transactions(spark.table(f"{target}.bronze_transactions")),
     "silver_transactions", "tx_month")
save(silver.clean_customers(spark.table(f"{target}.bronze_customers")), "silver_customers")
save(silver.clean_merchants(spark.table(f"{target}.bronze_merchants")), "silver_merchants")

# COMMAND ----------

# MAGIC %md ## Gold

# COMMAND ----------

enriched = gold.enrich(
    spark.table(f"{target}.silver_transactions"),
    spark.table(f"{target}.silver_customers"),
    spark.table(f"{target}.silver_merchants"),
)
save(gold.daily_kpis(enriched), "gold_daily_kpis")
save(gold.category_monthly(enriched), "gold_category_monthly")
save(gold.customer_360(enriched), "gold_customer_360")

# COMMAND ----------

display(spark.table(f"{target}.gold_category_monthly").orderBy("tx_month", "category"))
