# PulseGrid Databricks Integration

A distributed lakehouse implementation of the PulseGrid
IoT Telemetry Analytics Platform using Databricks,
Apache Spark, Delta Lake, and Unity Catalog.

## Architecture

- Bronze: Raw JSONL telemetry ingestion with metadata.
- Silver: Schema validation, deduplication, quarantine,
  and incremental processing (planned).
- Gold: Business-ready telemetry analytics (planned).

## Current Implementation

- Unity Catalog schema and managed Volume.
- Initial PySpark ingestion of 761 simulated IoT records.
- Persistent Bronze Delta table.
- Source-to-target record count validation.
- Existing local pipeline retains all 29 passing tests.

## Notebook Execution Order

1. 00_setup.py
2. Upload telemetry.jsonl to the raw_telemetry Volume.
3. 01_bronze_ingestion.py

The Bronze notebook initializes the table once and
does not overwrite an existing table.

## Future Enhancements

- Incremental and idempotent Bronze ingestion.
- Silver Delta MERGE operations.
- Data quality reporting and quarantine tables.
- Gold analytics and Change Data Feed processing.
- Power BI dashboards and machine learning integration.
