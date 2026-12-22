# Databricks notebook source
from pyspark.sql import functions as F
from pyspark.sql.window import Window

CATALOG = "workspace"
SCHEMA = "pulsegrid"

QUALITY_METRICS_TABLE = (
    f"{CATALOG}.{SCHEMA}.pipeline_quality_metrics"
)

spark.sql("SET TIME ZONE 'UTC'")

quality_history_df = spark.table(QUALITY_METRICS_TABLE)

print("Quality monitoring initialized successfully!")

# COMMAND ----------

latest_run_df = spark.sql(f"""
    SELECT *
    FROM {QUALITY_METRICS_TABLE}
    ORDER BY run_timestamp DESC, run_id DESC
    LIMIT 1
""")

display(latest_run_df)

# COMMAND ----------

MIN_ACCEPTANCE_RATE = 85.0
MAX_REJECTION_RATE = 5.0
MAX_DUPLICATE_RATE = 5.0
REQUIRED_RECONCILIATION_RATE = 100.0

print("Quality thresholds configured!")

# COMMAND ----------

quality_status_df = (
    latest_run_df
    .withColumn(
        "acceptance_status",
        F.when(
            F.col("acceptance_rate").isNull(), "N/A"
        ).when(
            F.col("acceptance_rate") >= MIN_ACCEPTANCE_RATE,
            "PASSED"
        ).otherwise("WARNING")
    )
    .withColumn(
        "rejection_status",
        F.when(
            F.col("rejection_rate").isNull(), "N/A"
        ).when(
            F.col("rejection_rate") <= MAX_REJECTION_RATE,
            "PASSED"
        ).otherwise("WARNING")
    )
    .withColumn(
        "duplicate_status",
        F.when(
            F.col("duplicate_rate").isNull(), "N/A"
        ).when(
            F.col("duplicate_rate") <= MAX_DUPLICATE_RATE,
            "PASSED"
        ).otherwise("WARNING")
    )
    .withColumn(
        "reconciliation_status",
        F.when(
            F.col("reconciliation_rate").isNull(), "N/A"
        ).when(
            F.col("reconciliation_rate")
            == REQUIRED_RECONCILIATION_RATE,
            "PASSED"
        ).otherwise("FAILED")
    )
)

display(
    quality_status_df.select(
        "run_id",
        "acceptance_status",
        "rejection_status",
        "duplicate_status",
        "reconciliation_status"
    )
)

# COMMAND ----------

status_columns = [
    "acceptance_status",
    "rejection_status",
    "duplicate_status",
    "reconciliation_status"
]

pipeline_health_df = (
    quality_status_df
    .withColumn(
        "quality_statuses",
        F.array(*[F.col(c) for c in status_columns])
    )
    .withColumn(
        "overall_health",
        F.when(
            F.array_contains("quality_statuses", "FAILED"),
            "FAILED"
        ).when(
            F.array_contains("quality_statuses", "WARNING"),
            "WARNING"
        ).when(
            F.array_contains("quality_statuses", "N/A"),
            "UNKNOWN"
        ).otherwise("HEALTHY")
    )
    .drop("quality_statuses")
)

display(
    pipeline_health_df.select(
        "run_id",
        *status_columns,
        "overall_health"
    )
)

# COMMAND ----------

history_window = Window.orderBy(
    "run_timestamp", "run_id"
)

quality_trends_df = (
    quality_history_df
    .withColumn(
        "previous_acceptance_rate",
        F.lag("acceptance_rate").over(history_window)
    )
    .withColumn(
        "acceptance_rate_change",
        F.round(
            F.col("acceptance_rate") -
            F.col("previous_acceptance_rate"),
            2
        )
    )
)

display(
    quality_trends_df.select(
        "run_id",
        "run_timestamp",
        "acceptance_rate",
        "previous_acceptance_rate",
        "acceptance_rate_change"
    ).orderBy("run_timestamp", "run_id")
)

# COMMAND ----------

history_window = Window.orderBy(
    "run_timestamp", "run_id"
)

full_quality_trends_df = (
    quality_trends_df
    .withColumn(
        "previous_rejection_rate",
        F.lag("rejection_rate").over(history_window)
    )
    .withColumn(
        "rejection_rate_change",
        F.round(
            F.col("rejection_rate") -
            F.col("previous_rejection_rate"),
            2
        )
    )
    .withColumn(
        "previous_duplicate_rate",
        F.lag("duplicate_rate").over(history_window)
    )
    .withColumn(
        "duplicate_rate_change",
        F.round(
            F.col("duplicate_rate") -
            F.col("previous_duplicate_rate"),
            2
        )
    )
)

display(
    full_quality_trends_df.select(
        "run_id",
        "run_timestamp",
        "acceptance_rate",
        "previous_acceptance_rate",
        "acceptance_rate_change",
        "rejection_rate",
        "previous_rejection_rate",
        "rejection_rate_change",
        "duplicate_rate",
        "previous_duplicate_rate",
        "duplicate_rate_change"
    ).orderBy("run_timestamp", "run_id")
)

# COMMAND ----------

duplicate_run_ids = (
    quality_history_df
    .groupBy("run_id")
    .count()
    .filter(F.col("count") > 1)
    .count()
)

assert duplicate_run_ids == 0, "Duplicate run IDs detected"

assert latest_run_df.count() == 1, "Expected one latest run"

assert (
    full_quality_trends_df.count() == quality_history_df.count()
), "Historical records missing from trend analysis"

print("All 3 monitoring checks passed!")

# COMMAND ----------
