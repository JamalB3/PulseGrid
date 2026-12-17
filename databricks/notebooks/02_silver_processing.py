# Databricks notebook source
from pyspark.sql import functions as F
from pyspark.sql import types as T

CATALOG = "workspace"
SCHEMA = "pulsegrid"

BRONZE_TABLE = f"{CATALOG}.{SCHEMA}.bronze_telemetry"
SILVER_TABLE = f"{CATALOG}.{SCHEMA}.silver_telemetry"
REJECTED_TABLE = f"{CATALOG}.{SCHEMA}.rejected_telemetry"

bronze_df = spark.table(BRONZE_TABLE)

print("Bronze records:", bronze_df.count())

bronze_df.printSchema()

display(bronze_df.limit(5))

# COMMAND ----------

telemetry_schema = T.StructType([
    T.StructField("event_id", T.StringType(), True),
    T.StructField("device_id", T.StringType(), True),
    T.StructField("building_id", T.StringType(), True),
    T.StructField("building", T.StringType(), True),
    T.StructField("floor", T.IntegerType(), True),
    T.StructField("room_id", T.StringType(), True),
    T.StructField("room", T.StringType(), True),
    T.StructField("room_type", T.StringType(), True),
    T.StructField("timestamp", T.StringType(), True),
    T.StructField("temperature", T.DoubleType(), True),
    T.StructField("humidity", T.DoubleType(), True),
    T.StructField("energy_usage", T.DoubleType(), True),
    T.StructField("air_quality", T.DoubleType(), True),
    T.StructField("occupancy", T.IntegerType(), True),
    T.StructField("_corrupt_record", T.StringType(), True)
])

print(telemetry_schema.simpleString())

# COMMAND ----------

parsed_df = (
    bronze_df
    .withColumn(
        "parsed_data",
        F.from_json(
            F.col("raw_payload"),
            telemetry_schema,
            {
                "mode": "PERMISSIVE",
                "columnNameOfCorruptRecord": "_corrupt_record"
            }
        )
    )
    .select(
        "parsed_data.*",
        "raw_payload",
        "source_file",
        "ingested_at"
    )
)

parsed_df.printSchema()

print("Parsed records:", parsed_df.count())

display(parsed_df.limit(10))

# COMMAND ----------

print("Bronze records:", bronze_df.count())
print("Parsed records:", parsed_df.count())

# COMMAND ----------

assert bronze_df.count() == parsed_df.count(), (
    "Record count changed during JSON parsing"
)

print("Record count validation passed!")

# COMMAND ----------

spark.sql("SET TIME ZONE 'UTC'")

prepared_df = parsed_df.withColumn(
    "timestamp",
    F.expr("try_cast(`timestamp` AS TIMESTAMP)")
)

prepared_df.printSchema()

display(
    prepared_df.select(
        "event_id",
        "device_id",
        "timestamp",
        "ingested_at"
    ).limit(5)
)

# COMMAND ----------

REQUIRED_COLUMNS = [
    "event_id",
    "device_id",
    "building_id",
    "building",
    "floor",
    "room_id",
    "room",
    "room_type",
    "timestamp",
    "temperature",
    "humidity",
    "energy_usage",
    "air_quality",
    "occupancy"
]

STRING_COLUMNS = [
    "event_id",
    "device_id",
    "building_id",
    "building",
    "room_id",
    "room",
    "room_type"
]

missing_required = F.lit(False)

for column in REQUIRED_COLUMNS:
    missing_required = (
        missing_required | F.col(column).isNull()
    )

blank_required = F.lit(False)

for column in STRING_COLUMNS:
    blank_required = (
        blank_required |
        (F.trim(F.col(column)) == "")
    )

# COMMAND ----------

validated_df = prepared_df.withColumn(
    "rejection_reason",

    F.when(
        F.col("_corrupt_record").isNotNull(),
        "JSON parsing error or type mismatch"
    )
    .when(
        F.col("timestamp").isNull(),
        "Missing or invalid timestamp"
    )
    .when(
        missing_required,
        "Missing required field"
    )
    .when(
        blank_required,
        "Blank required field"
    )
    .when(
        ~F.col("temperature").between(50, 120),
        "Out-of-range temperature"
    )
    .when(
        ~F.col("humidity").between(0, 100),
        "Out-of-range humidity"
    )
    .when(
        (F.col("energy_usage") < 0) |
        F.isnan("energy_usage") |
        (F.col("energy_usage") == float("inf")),
        "Invalid energy usage"
    )
    .when(
        ~F.col("air_quality").between(0, 500),
        "Out-of-range air quality"
    )
    .when(
        F.col("occupancy") < 0,
        "Negative occupancy"
    )
    .otherwise(F.lit(None).cast("string"))
)

# COMMAND ----------

display(
    validated_df
    .groupBy("rejection_reason")
    .count()
    .orderBy(F.desc("count"))
)

# COMMAND ----------

valid_df = validated_df.filter(
    F.col("rejection_reason").isNull()
)

rejected_df = validated_df.filter(
    F.col("rejection_reason").isNotNull()
)

bronze_count = bronze_df.count()
valid_count = valid_df.count()
rejected_count = rejected_df.count()

print("Bronze records:", bronze_count)
print("Valid before deduplication:", valid_count)
print("Rejected records:", rejected_count)

assert bronze_count == valid_count + rejected_count

print("Data reconciliation passed!")

# COMMAND ----------

duplicate_events_df = (
    valid_df
    .groupBy("event_id")
    .count()
    .filter(F.col("count") > 1)
    .orderBy(F.desc("count"))
)

print("Event IDs with duplicates:", duplicate_events_df.count())

display(duplicate_events_df.limit(10))

# COMMAND ----------

conflicting_events_df = (
    valid_df
    .groupBy("event_id")
    .agg(
        F.countDistinct("raw_payload").alias("payload_versions")
    )
    .filter(F.col("payload_versions") > 1)
)

conflict_count = conflicting_events_df.count()

print("Event IDs with different raw payloads:", conflict_count)

display(conflicting_events_df.limit(10))

# COMMAND ----------

assert conflict_count == 0, "Conflicting events require investigation"

from pyspark.sql.window import Window

dedup_window = (
    Window
    .partitionBy("event_id")
    .orderBy(
        F.col("ingested_at").asc_nulls_last(),
        F.col("source_file").asc_nulls_last(),
        F.col("raw_payload").asc_nulls_last()
    )
)

silver_df = (
    valid_df
    .withColumn("row_num", F.row_number().over(dedup_window))
    .filter(F.col("row_num") == 1)
    .drop("row_num", "_corrupt_record", "rejection_reason")
)

silver_count = silver_df.count()
duplicates_removed = valid_count - silver_count

print("Valid before deduplication:", valid_count)
print("Duplicates removed:", duplicates_removed)
print("Final Silver records:", silver_count)

assert bronze_count == (
    silver_count + rejected_count + duplicates_removed
)

print("Final data reconciliation passed!")

# COMMAND ----------

silver_df.createOrReplaceTempView("silver_output")
rejected_df.createOrReplaceTempView("rejected_output")

spark.sql(f"""
    CREATE OR REPLACE TABLE {SILVER_TABLE}
    USING DELTA
    AS SELECT * FROM silver_output
""")

spark.sql(f"""
    CREATE OR REPLACE TABLE {REJECTED_TABLE}
    USING DELTA
    AS SELECT * FROM rejected_output
""")

print("Silver and quarantine Delta tables created successfully.")

# COMMAND ----------

saved_silver = spark.table(SILVER_TABLE)
saved_rejected = spark.table(REJECTED_TABLE)

saved_silver_count = saved_silver.count()
saved_rejected_count = saved_rejected.count()

unique_event_count = (
    saved_silver
    .select("event_id")
    .distinct()
    .count()
)

print("Saved Silver records:", saved_silver_count)
print("Saved rejected records:", saved_rejected_count)
print("Unique Silver event IDs:", unique_event_count)

assert saved_silver_count == silver_count
assert saved_rejected_count == rejected_count
assert unique_event_count == saved_silver_count

assert bronze_count == (
    saved_silver_count
    + saved_rejected_count
    + duplicates_removed
)

print("All persisted table validation checks passed!")

# COMMAND ----------

display(
    spark.sql(f"DESCRIBE DETAIL {SILVER_TABLE}")
    .select("name", "format", "numFiles", "sizeInBytes")
)

display(
    spark.sql(f"DESCRIBE HISTORY {SILVER_TABLE}")
    .select("version", "operation", "timestamp")
)

# COMMAND ----------
