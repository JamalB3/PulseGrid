# Databricks notebook source
from pyspark.sql import functions as F

CATALOG = "workspace"
SCHEMA = "pulsegrid"

SILVER_TABLE = f"{CATALOG}.{SCHEMA}.silver_telemetry"

LOCATION_TABLE = f"{CATALOG}.{SCHEMA}.gold_location_metrics"
HOURLY_TABLE = f"{CATALOG}.{SCHEMA}.gold_hourly_metrics"
DEVICE_HEALTH_TABLE = f"{CATALOG}.{SCHEMA}.gold_device_health"

DEVICE_OFFLINE_MINUTES = 5
TEMPERATURE_ALERT_THRESHOLD = 78

spark.sql("SET TIME ZONE 'UTC'")

# COMMAND ----------

silver_df = spark.table(SILVER_TABLE)

silver_count = silver_df.count()

print("Silver records loaded:", silver_count)

assert silver_count > 0, "Silver table is empty"

silver_df.printSchema()

display(silver_df.limit(5))

# COMMAND ----------

LOCATION_COLUMNS = [
    "building_id",
    "building",
    "floor",
    "room_id",
    "room",
    "room_type",
]

# COMMAND ----------

location_metrics_df = (
    silver_df
    .groupBy(*LOCATION_COLUMNS)
    .agg(
        F.count("event_id").alias("total_events"),
        F.countDistinct("device_id").alias("unique_devices"),

        F.bround(F.avg("temperature"), 2)
        .alias("average_temperature"),

        F.bround(F.max("temperature"), 2)
        .alias("maximum_temperature"),

        F.bround(F.avg("humidity"), 2)
        .alias("average_humidity"),

        F.bround(F.sum("energy_usage"), 2)
        .alias("total_energy_usage"),

        F.bround(F.avg("energy_usage"), 2)
        .alias("average_energy_usage"),

        F.bround(F.avg("air_quality"), 2)
        .alias("average_air_quality"),

        F.bround(F.avg("occupancy"), 2)
        .alias("average_occupancy"),

        F.max("occupancy").alias("maximum_occupancy"),
    )
)

print("Location metric rows:", location_metrics_df.count())

display(location_metrics_df)

# COMMAND ----------

location_event_count = (
    location_metrics_df
    .agg(F.sum("total_events").alias("total"))
    .first()["total"]
)

print("Silver records:", silver_count)
print("Aggregated location events:", location_event_count)

assert location_event_count == silver_count

print("Location metrics reconciliation passed!")

# COMMAND ----------

hourly_df = silver_df.withColumn(
    "event_hour",
    F.date_trunc("hour", F.col("timestamp"))
)

display(
    hourly_df.select(
        "event_id",
        "timestamp",
        "event_hour"
    ).limit(10)
)

# COMMAND ----------

hourly_metrics_df = (
    hourly_df
    .groupBy("event_hour", *LOCATION_COLUMNS)
    .agg(
        F.count("event_id").alias("event_count"),

        F.bround(F.avg("temperature"), 2)
        .alias("average_temperature"),

        F.bround(F.avg("humidity"), 2)
        .alias("average_humidity"),

        F.bround(F.sum("energy_usage"), 2)
        .alias("total_energy_usage"),

        F.bround(F.avg("air_quality"), 2)
        .alias("average_air_quality"),

        F.bround(F.avg("occupancy"), 2)
        .alias("average_occupancy")
    )
)

print("Hourly metric rows:", hourly_metrics_df.count())

display(
    hourly_metrics_df.orderBy("event_hour", "room_id")
)

# COMMAND ----------

hourly_event_count = (
    hourly_metrics_df
    .agg(F.sum("event_count").alias("total"))
    .first()["total"]
)

print("Silver records:", silver_count)
print("Aggregated hourly events:", hourly_event_count)

assert hourly_event_count == silver_count

print("Hourly metrics reconciliation passed!")

# COMMAND ----------

device_health_df = (
    silver_df
    .groupBy("device_id", *LOCATION_COLUMNS)
    .agg(
        F.count("event_id").alias("total_events"),

        F.max("timestamp")
        .alias("last_event_timestamp"),

        F.avg("temperature")
        .alias("average_temperature"),

        F.max("temperature")
        .alias("maximum_temperature"),

        F.avg("energy_usage")
        .alias("average_energy_usage")
    )
)

display(device_health_df)

# COMMAND ----------

reference_df = silver_df.agg(
    F.max("timestamp").alias("reference_timestamp")
)

device_health_df = (
    device_health_df
    .crossJoin(reference_df)
    .withColumn(
        "minutes_since_last_event",
        F.bround(
            (
                F.col("reference_timestamp").cast("double")
                - F.col("last_event_timestamp").cast("double")
            ) / 60,
            2
        )
    )
)

display(device_health_df)

# COMMAND ----------

device_health_df = (
    device_health_df
    .withColumn(
        "temperature_alert",
        F.col("maximum_temperature")
        > TEMPERATURE_ALERT_THRESHOLD
    )
    .withColumn(
        "device_status",
        F.when(
            F.col("minutes_since_last_event")
            > DEVICE_OFFLINE_MINUTES,
            "offline"
        ).otherwise("online")
    )
)

for column in [
    "average_temperature",
    "maximum_temperature",
    "average_energy_usage"
]:
    device_health_df = device_health_df.withColumn(
        column,
        F.bround(F.col(column), 2)
    )

print("Device health rows:", device_health_df.count())

display(device_health_df)

# COMMAND ----------

device_event_count = (
    device_health_df
    .agg(F.sum("total_events").alias("total"))
    .first()["total"]
)

assert device_event_count == silver_count

print("Device health reconciliation passed!")

display(
    device_health_df
    .groupBy("device_status", "temperature_alert")
    .count()
)

# COMMAND ----------

gold_outputs = [
    (LOCATION_TABLE, location_metrics_df),
    (HOURLY_TABLE, hourly_metrics_df),
    (DEVICE_HEALTH_TABLE, device_health_df)
]

for table_name, dataframe in gold_outputs:

    dataframe.createOrReplaceTempView("gold_output")

    spark.sql(f"""
        CREATE OR REPLACE TABLE {table_name}
        USING DELTA
        AS SELECT * FROM gold_output
    """)

    print(f"Successfully created: {table_name}")

# COMMAND ----------

gold_validation = [
    (LOCATION_TABLE, "total_events"),
    (HOURLY_TABLE, "event_count"),
    (DEVICE_HEALTH_TABLE, "total_events")
]

for table_name, count_column in gold_validation:

    saved_df = spark.table(table_name)

    table_count = saved_df.count()

    event_count = (
        saved_df
        .agg(F.sum(count_column).alias("total"))
        .first()["total"]
    )

    print(f"Table: {table_name}")
    print(f"Table rows: {table_count}")
    print(f"Represented events: {event_count}")

    assert table_count > 0
    assert event_count == silver_count

    print("Validation passed!\n")

# COMMAND ----------

display(
    spark.sql(f"SHOW TABLES IN {CATALOG}.{SCHEMA}")
)

# COMMAND ----------
