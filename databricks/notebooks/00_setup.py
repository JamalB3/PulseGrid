# Databricks notebook source

# PulseGrid - Databricks Environment Setup

CATALOG = "workspace"
SCHEMA = "pulsegrid"
VOLUME = "raw_telemetry"

spark.sql(f"""
    CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}
""")

spark.sql(f"""
    CREATE VOLUME IF NOT EXISTS
    {CATALOG}.{SCHEMA}.{VOLUME}
""")

RAW_DATA_PATH = f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}"

print("PulseGrid environment initialized.")
print("Catalog:", CATALOG)
print("Schema:", SCHEMA)
print("Volume:", VOLUME)
print("Raw data path:", RAW_DATA_PATH)

display(spark.sql(f"SHOW VOLUMES IN {CATALOG}.{SCHEMA}"))
