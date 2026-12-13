"""Couche bronze : données brutes, telles que reçues, avec métadonnées d'ingestion."""
import pyspark.sql.functions as F
from pyspark.sql import DataFrame, SparkSession


def read_landing_csv(spark: SparkSession, path: str) -> DataFrame:
    """Lit les fichiers déposés : toutes les colonnes restent en texte (aucune perte)."""
    return spark.read.option("header", True).csv(path)


def add_ingestion_metadata(df: DataFrame, source: str) -> DataFrame:
    return df.withColumn("_ingested_at", F.current_timestamp()).withColumn(
        "_source", F.lit(source)
    )
