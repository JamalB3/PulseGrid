# Databricks notebook source

from pyspark.sql import functions as F

CATALOG = "workspace"
SCHEMA = "pulsegrid"

RAW_DATA_PATH = (
    "/Volumes/workspace/pulsegrid/"
    "raw_telemetry/telemetry.jsonl"
)

BRONZE_TABLE = f"{CATALOG}.{SCHEMA}.bronze_telemetry"

# COMMAND ----------

# Load raw telemetry and add ingestion metadata
raw_df = spark.read.text(RAW_DATA_PATH)

bronze_df = (
    raw_df
    .withColumnRenamed("value", "raw_payload")
    .withColumn("source_file", F.lit(RAW_DATA_PATH))
    .withColumn("ingested_at", F.current_timestamp())
)

print("Records loaded:", bronze_df.count())

# COMMAND ----------

# Initialize the Bronze Delta table
bronze_df.createOrReplaceTempView("bronze_staging")

spark.sql(f"""
    CREATE TABLE {BRONZE_TABLE}
    USING DELTA
    AS SELECT * FROM bronze_staging
""")

# COMMAND ----------

# Validate ingestion
persisted_bronze_df = spark.table(BRONZE_TABLE)

source_count = raw_df.count()
bronze_count = persisted_bronze_df.count()

print("Source records:", source_count)
print("Bronze records:", bronze_count)

assert source_count == bronze_count, "Record count mismatch"

print("Bronze ingestion validation passed.")

persisted_bronze_df.printSchema()
display(persisted_bronze_df.limit(5))

# COMMAND ----------

# Inspect Delta metadata and history
display(spark.sql(f"DESCRIBE DETAIL {BRONZE_TABLE}"))
display(spark.sql(f"DESCRIBE HISTORY {BRONZE_TABLE}"))
