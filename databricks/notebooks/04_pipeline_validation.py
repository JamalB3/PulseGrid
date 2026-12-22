# Databricks notebook source
from pyspark.sql import functions as F

CATALOG = "workspace"
SCHEMA = "pulsegrid"

BRONZE_TABLE = f"{CATALOG}.{SCHEMA}.bronze_telemetry"
SILVER_TABLE = f"{CATALOG}.{SCHEMA}.silver_telemetry"
REJECTED_TABLE = f"{CATALOG}.{SCHEMA}.rejected_telemetry"

LOCATION_TABLE = f"{CATALOG}.{SCHEMA}.gold_location_metrics"
HOURLY_TABLE = f"{CATALOG}.{SCHEMA}.gold_hourly_metrics"
DEVICE_HEALTH_TABLE = f"{CATALOG}.{SCHEMA}.gold_device_health"

spark.sql("SET TIME ZONE 'UTC'")

dbutils.widgets.text("pipeline_run_id", "")

pipeline_run_id = dbutils.widgets.get(
    "pipeline_run_id"
).strip()

# COMMAND ----------

tables = {
    "bronze": BRONZE_TABLE,
    "silver": SILVER_TABLE,
    "rejected": REJECTED_TABLE,
    "location": LOCATION_TABLE,
    "hourly": HOURLY_TABLE,
    "device_health": DEVICE_HEALTH_TABLE
}

dataframes = {}
record_counts = {}

for name, table_name in tables.items():
    dataframes[name] = spark.table(table_name)

    record_counts[name] = dataframes[name].count()

    print(f"{name}: {record_counts[name]} records")

print("\nAll six tables successfully loaded!")

# COMMAND ----------

silver_df = dataframes["silver"]

required_columns = [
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

missing_columns = [
    column
    for column in required_columns
    if column not in silver_df.columns
]

assert not missing_columns, (
    f"Missing required columns: {missing_columns}"
)

null_counts = silver_df.select(
    *[
        F.count(
            F.when(F.col(column).isNull(), 1)
        ).alias(column)
        for column in required_columns
    ]
)

display(null_counts)

assert all(
    count == 0
    for count in null_counts.first()
), "Silver contains missing required values"

print("Silver completeness validation passed!")

# COMMAND ----------

duplicate_events_df = (
    silver_df
    .groupBy("event_id")
    .count()
    .filter(F.col("count") > 1)
)

duplicate_count = duplicate_events_df.count()

print("Duplicate event IDs:", duplicate_count)

assert duplicate_count == 0, (
    "Duplicate event IDs found in Silver"
)

print("Silver uniqueness validation passed!")

# COMMAND ----------

invalid_records_df = silver_df.filter(
    (~F.col("temperature").between(50, 120)) |
    (~F.col("humidity").between(0, 100)) |
    (F.col("energy_usage") < 0) |
    F.isnan("energy_usage") |
    (F.col("energy_usage") == float("inf")) |
    (~F.col("air_quality").between(0, 500)) |
    (F.col("occupancy") < 0)
)

invalid_count = invalid_records_df.count()

print("Invalid Silver records:", invalid_count)

assert invalid_count == 0, (
    "Silver contains invalid telemetry"
)

print("Silver business rule validation passed!")

# COMMAND ----------

# validate rejected records
bronze_df = dataframes["bronze"]
rejected_df = dataframes["rejected"]

missing_reasons = rejected_df.filter(
    F.col("rejection_reason").isNull() |
    (F.trim(F.col("rejection_reason")) == "")
).count()

print("Rejected records:", rejected_df.count())
print("Missing rejection reasons:", missing_reasons)

assert missing_reasons == 0, (
    "Rejected records must contain a rejection reason"
)

display(
    rejected_df
    .groupBy("rejection_reason")
    .count()
    .orderBy(F.desc("count"))
)

print("Quarantine validation passed!")

# COMMAND ----------

lineage_columns = [
    "raw_payload",
    "source_file",
    "ingested_at"
]

bronze_records = bronze_df.select(*lineage_columns)
rejected_records = rejected_df.select(*lineage_columns)

assert rejected_records.exceptAll(
    bronze_records
).count() == 0, "Rejected records missing from Bronze"

candidate_df = bronze_records.exceptAll(
    rejected_records
).withColumn(
    "event_id",
    F.get_json_object("raw_payload", "$.event_id")
)

candidate_count = candidate_df.count()

unique_candidate_count = (
    candidate_df
    .select("event_id")
    .distinct()
    .count()
)

duplicate_occurrences = (
    candidate_count - unique_candidate_count
)

print("Records after removing rejected:", candidate_count)
print("Unique candidate events:", unique_candidate_count)
print("Duplicate occurrences:", duplicate_occurrences)

# COMMAND ----------

expected_events = (
    candidate_df
    .select("event_id", "raw_payload")
    .distinct()
)

actual_events = silver_df.select(
    "event_id",
    "raw_payload"
)

missing_events = expected_events.exceptAll(
    actual_events
).count()

unexpected_events = actual_events.exceptAll(
    expected_events
).count()

print("Missing Silver events:", missing_events)
print("Unexpected Silver events:", unexpected_events)

assert missing_events == 0
assert unexpected_events == 0

assert record_counts["bronze"] == (
    record_counts["silver"]
    + record_counts["rejected"]
    + duplicate_occurrences
), "Bronze-to-Silver reconciliation failed"

print("Bronze-to-Silver reconciliation passed!")

# COMMAND ----------

location_columns = [
    "building_id",
    "building",
    "floor",
    "room_id",
    "room",
    "room_type"
]

gold_checks = [
    (
        "location",
        silver_df,
        location_columns,
        "total_events"
    ),
    (
        "hourly",
        silver_df.withColumn(
            "event_hour",
            F.date_trunc("hour", F.col("timestamp"))
        ),
        ["event_hour"] + location_columns,
        "event_count"
    ),
    (
        "device_health",
        silver_df,
        ["device_id"] + location_columns,
        "total_events"
    )
]

for name, source_df, group_columns, count_column in gold_checks:

    expected_df = (
        source_df
        .groupBy(*group_columns)
        .agg(
            F.count("event_id").alias(count_column)
        )
    )

    actual_df = dataframes[name].select(
        *group_columns,
        count_column
    )

    missing = expected_df.exceptAll(actual_df).count()
    unexpected = actual_df.exceptAll(expected_df).count()

    print(f"Table: {name}")
    print(f"Missing or mismatched groups: {missing}")
    print(f"Unexpected or mismatched groups: {unexpected}")

    assert missing == 0 and unexpected == 0, (
        f"Gold validation failed: {name}"
    )

    print("Validation passed!\n")

# COMMAND ----------

expected_metrics = (
    silver_df
    .groupBy(*location_columns)
    .agg(
        F.bround(
            F.avg("temperature"), 2
        ).alias("average_temperature"),

        F.bround(
            F.sum("energy_usage"), 2
        ).alias("total_energy_usage")
    )
)

actual_metrics = dataframes["location"].select(
    *location_columns,
    "average_temperature",
    "total_energy_usage"
)

missing_metrics = expected_metrics.exceptAll(
    actual_metrics
).count()

unexpected_metrics = actual_metrics.exceptAll(
    expected_metrics
).count()

print("Missing or mismatched metrics:", missing_metrics)
print("Unexpected or mismatched metrics:", unexpected_metrics)

assert missing_metrics == 0
assert unexpected_metrics == 0

print("Gold business metric validation passed!")

# COMMAND ----------

bronze_count = record_counts["bronze"]
silver_count = record_counts["silver"]
rejected_count = record_counts["rejected"]

def calculate_rate(count, total):
    if total == 0:
        return None

    return count / total * 100

def format_rate(rate):
    if rate is None:
        return "N/A"

    return f"{rate:.2f}%"

acceptance_rate = calculate_rate(silver_count, bronze_count)
rejection_rate = calculate_rate(rejected_count, bronze_count)
duplicate_rate = calculate_rate(duplicate_occurrences, bronze_count)

print("=" * 50)
print("PULSEGRID - PIPELINE VALIDATION REPORT")
print("=" * 50)

print(f"Bronze records:       {bronze_count}")
print(f"Silver records:       {silver_count}")
print(f"Rejected records:     {rejected_count}")
print(f"Duplicates removed:   {duplicate_occurrences}")

print("-" * 50)

print(f"Acceptance rate:      {format_rate(acceptance_rate)}")
print(f"Rejection rate:       {format_rate(rejection_rate)}")
print(f"Duplicate rate:       {format_rate(duplicate_rate)}")

print("-" * 50)

print(f"Gold location rows:   {record_counts['location']}")
print(f"Gold hourly rows:     {record_counts['hourly']}")
print(f"Gold health rows:     {record_counts['device_health']}")

print("=" * 50)
print("STATUS: ALL IMPLEMENTED VALIDATION CHECKS PASSED")
print("=" * 50)

# COMMAND ----------

assert calculate_rate(80, 100) == 80.0
assert calculate_rate(0, 100) == 0.0
assert calculate_rate(0, 0) is None

assert format_rate(80.0) == "80.00%"
assert format_rate(0.0) == "0.00%"
assert format_rate(None) == "N/A"

print("All 6 rate calculation and formatting tests passed!")

# COMMAND ----------

QUALITY_METRICS_TABLE = f"{CATALOG}.{SCHEMA}.pipeline_quality_metrics"

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {QUALITY_METRICS_TABLE} (
        run_id STRING,
        run_timestamp TIMESTAMP,
        bronze_count BIGINT,
        silver_count BIGINT,
        rejected_count BIGINT,
        duplicate_count BIGINT,
        acceptance_rate DOUBLE,
        rejection_rate DOUBLE,
        duplicate_rate DOUBLE,
        reconciliation_rate DOUBLE,
        validation_status STRING
    )
    USING DELTA
""")

print(f"Quality metrics table ready: {QUALITY_METRICS_TABLE}")

# COMMAND ----------

from uuid import uuid4
from datetime import datetime, timezone

run_id = pipeline_run_id or str(uuid4())
run_timestamp = datetime.now(timezone.utc)

reconciliation_rate = calculate_rate(
    silver_count + rejected_count + duplicate_occurrences,
    bronze_count
)

quality_record = [(
    run_id,
    run_timestamp,
    bronze_count,
    silver_count,
    rejected_count,
    duplicate_occurrences,
    acceptance_rate,
    rejection_rate,
    duplicate_rate,
    reconciliation_rate,
    "PASSED"
)]

quality_schema = spark.table(QUALITY_METRICS_TABLE).schema

quality_metrics_df = spark.createDataFrame(
    quality_record,
    schema=quality_schema
)

display(quality_metrics_df)

# COMMAND ----------

quality_metrics_df.createOrReplaceTempView(
    "incoming_quality_metrics"
)

spark.sql(f"""
    MERGE INTO {QUALITY_METRICS_TABLE} AS target
    USING incoming_quality_metrics AS source
    ON target.run_id = source.run_id

    WHEN MATCHED THEN
        UPDATE SET *

    WHEN NOT MATCHED THEN
        INSERT *
""")

print("Quality metrics successfully merged!")

# COMMAND ----------

quality_history_df = spark.table(QUALITY_METRICS_TABLE)

print(f"Total recorded runs: {quality_history_df.count()}")

display(
    quality_history_df.orderBy(
        F.desc("run_timestamp")
    )
)

# COMMAND ----------
