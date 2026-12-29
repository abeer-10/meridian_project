# Project Meridian: Bronze layer (Lakeflow Spark Declarative Pipelines)
# Append-only. No filtering, deduplication or reshaping of business columns.
from pyspark import pipelines as dp
from pyspark.sql import functions as F

CATALOG = spark.conf.get("meridian_t15", "meridian_t15")  # pipeline configuration parameter
ROOT = f"/Volumes/{CATALOG}/landing/raw_files"


def define_bronze(entity):
    @dp.table(
        name=f"{CATALOG}.bronze.{entity}",
        comment=f"Raw {entity} files, append-only, with file lineage",
    )
    def load():
        return (
            spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "csv")
            .option("header", "true")
            # batch number comes from the file path, not partition inference
            .option("cloudFiles.partitionColumns", "")
            .load(f"{ROOT}/{entity}/")
            .select(
                "*",
                F.col("_metadata.file_path").alias("_source_file"),
                F.current_timestamp().alias("_ingested_at"),
                F.regexp_extract("_metadata.file_path", r"batch=(\d+)", 1)
                .cast("int")
                .alias("_batch_id"),
            )
        )


for entity in ["daily", "hourly", "city", "taxi_daily"]:
    define_bronze(entity)
