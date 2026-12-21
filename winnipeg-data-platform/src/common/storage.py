"""Storage abstraction: Parquet folders locally, Delta tables in Unity Catalog on Databricks."""
import shutil

from pyspark.sql import DataFrame, SparkSession

from . import config


def fq(layer: str, table: str) -> str:
    return f"{config.CATALOG}.{layer}.{table}"


def _path(layer: str, table: str) -> str:
    return str(config.WAREHOUSE / layer / table)


def ensure_schemas(spark: SparkSession):
    if config.ON_DATABRICKS:
        spark.sql(f"CREATE CATALOG IF NOT EXISTS {config.CATALOG}")
        for s in (config.BRONZE, config.SILVER, config.GOLD, config.OPS):
            spark.sql(f"CREATE SCHEMA IF NOT EXISTS {config.CATALOG}.{s}")
    else:
        config.WAREHOUSE.mkdir(parents=True, exist_ok=True)


def exists(spark: SparkSession, layer: str, table: str) -> bool:
    if config.ON_DATABRICKS:
        return spark.catalog.tableExists(fq(layer, table))
    return (config.WAREHOUSE / layer / table).exists()


def read(spark: SparkSession, layer: str, table: str) -> DataFrame:
    if config.ON_DATABRICKS:
        return spark.table(fq(layer, table))
    return spark.read.option("mergeSchema", "true").parquet(_path(layer, table))


def write(df: DataFrame, layer: str, table: str, mode: str = "overwrite") -> None:
    if config.ON_DATABRICKS:
        w = df.write.format("delta").mode(mode)
        w = w.option("overwriteSchema", "true") if mode == "overwrite" else w.option("mergeSchema", "true")
        w.saveAsTable(fq(layer, table))
        return
    if mode == "overwrite":
        df = df.localCheckpoint(eager=True)      # break lineage: safe to overwrite a table we read from
    df.write.mode(mode).parquet(_path(layer, table))


def drop(layer: str, table: str) -> None:
    shutil.rmtree(_path(layer, table), ignore_errors=True)
