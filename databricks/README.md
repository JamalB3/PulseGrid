# PulseGrid Databricks Integration

A distributed lakehouse implementation of the PulseGrid IoT
Telemetry Analytics Platform using Databricks, Apache Spark,
PySpark, Delta Lake, and Unity Catalog.

## Implementation Status

The initial batch-oriented Medallion pipeline is implemented
and validated using simulated IoT telemetry.

- [x] Unity Catalog schema and managed Volume
- [x] Bronze telemetry ingestion
- [x] Explicit JSON schema parsing
- [x] Silver data quality validation
- [x] Invalid-event quarantine
- [x] Deterministic event deduplication
- [x] Gold analytics and device-health metrics
- [x] Persisted-table validation
- [x] End-to-end data reconciliation
- [x] Persistent pipeline quality metrics
- [x] Run-level Delta MERGE persistence
- [x] Configurable data quality thresholds
- [x] Pipeline health classification
- [x] Historical data quality trend analysis
- [x] Monitoring integrity checks
- [ ] Incremental ingestion
- [ ] Workflow orchestration
- [ ] BI dashboard integration

## Lakehouse Architecture

```mermaid
flowchart TD
    A[Simulated JSONL Telemetry] --> B[Unity Catalog Volume]
    B --> C[Bronze Delta Table]
    C --> D[Schema Parsing and Validation]
    D -->|Invalid| E[Quarantine Delta Table]
    D -->|Valid| F[Deduplication]
    F --> G[Silver Delta Table]
    G --> H[Gold Location Metrics]
    G --> I[Gold Hourly Metrics]
    G --> J[Gold Device Health]
    C --> K[Pipeline Validation]
    E --> K
    G --> K
    H --> K
    I --> K
    J --> K
    K --> L[Pipeline Quality Metrics Delta Table]
    L --> M[Data Quality Monitoring]
    M --> N[Pipeline Health Classification]
    M --> O[Historical Quality Trends]
```

## Environment

- Databricks Free Edition
- Apache Spark and PySpark
- Delta Lake
- Unity Catalog
- Serverless compute
- UTC timestamp processing

### Unity Catalog Configuration

| Resource | Value         |
| -------- | ------------- |
| Catalog  | workspace     |
| Schema   | pulsegrid     |
| Volume   | raw_telemetry |

Raw telemetry location:

```text
/Volumes/workspace/pulsegrid/raw_telemetry/
```

Catalog and schema names may be adjusted for other Databricks
workspaces.

## Notebook Execution Order

| Notebook                      | Responsibility                                                                       |
| ----------------------------- | ------------------------------------------------------------------------------------ |
| 00_setup.py                   | Initialize catalog resources                                                         |
| 01_bronze_ingestion.py        | Ingest raw JSONL telemetry                                                           |
| 02_silver_processing.py       | Parse, validate, quarantine, and deduplicate                                         |
| 03_gold_analytics.py          | Generate business-ready aggregations                                                 |
| 04_pipeline_validation.py     | Validate persisted tables and reconcile data                                         |
| 05_data_quality_monitoring.py | Evaluate quality thresholds, classify pipeline health, and analyze historical trends |

### Execution Instructions

1. Import the Python source notebooks into Databricks.
2. Run `00_setup.py`.
3. Upload `telemetry.jsonl` into the raw_telemetry Volume.
4. Run `01_bronze_ingestion.py`.
5. Run `02_silver_processing.py`.
6. Run `03_gold_analytics.py`.
7. Run `04_pipeline_validation.py`.
8. Review the generated pipeline validation report.
9. Run `05_data_quality_monitoring.py`.
10. Review pipeline health, quality warnings, and historical trends.

The Bronze notebook initializes the table once and does not
overwrite an existing Bronze table.

Silver, quarantine, and Gold tables use full-refresh Delta
table replacement for the existing Bronze dataset.

## Persistent Delta Tables

All seven tables are stored within `workspace.pulsegrid`.

| Table                    | Purpose                                                 | Observed Rows |
| ------------------------ | ------------------------------------------------------- | ------------: |
| bronze_telemetry         | Raw telemetry and ingestion metadata                    |           761 |
| silver_telemetry         | Validated unique telemetry                              |           673 |
| rejected_telemetry       | Invalid events and rejection reasons                    |            46 |
| gold_location_metrics    | Room-level analytics                                    |             5 |
| gold_hourly_metrics      | Hourly room-level analytics                             |            10 |
| gold_device_health       | Device-location health metrics                          |             5 |
| pipeline_quality_metrics | Historical run-level quality and reconciliation metrics |             2 |

The row counts describe the observed validation dataset.
They are not hardcoded pipeline requirements.

## Bronze Layer

The Bronze layer preserves the raw telemetry payload before
downstream transformations.

### Bronze Schema

| Column      | Data Type | Responsibility                  |
| ----------- | --------- | ------------------------------- |
| raw_payload | STRING    | Original JSON telemetry message |
| source_file | STRING    | Source ingestion location       |
| ingested_at | TIMESTAMP | Ingestion timestamp             |

The original payload is retained to support auditing,
debugging, traceability, and reprocessing.

The current source_file value records the source directory.
Capturing individual filenames is a future improvement.

## Silver Layer

The Silver notebook transforms raw JSON telemetry into
structured, validated records.

### Processing Steps

1. Load the persisted Bronze Delta table.
2. Parse JSON using an explicitly defined Spark schema.
3. Normalize event timestamps to UTC.
4. Validate required fields and business rules.
5. Assign rejection reasons to invalid records.
6. Separate valid records from rejected records.
7. Identify duplicate event IDs.
8. Check valid duplicate IDs for conflicting raw payloads.
9. Deduplicate valid telemetry using Spark window functions.
10. Persist Silver and quarantine Delta tables.
11. Validate persisted record counts and event uniqueness.

### Business Rules

| Field                  | Validation Rule           |
| ---------------------- | ------------------------- |
| Required fields        | Present and non-null      |
| Required string fields | Non-blank                 |
| Timestamp              | Valid timestamp           |
| Temperature            | 50–120 degrees Fahrenheit |
| Humidity               | 0–100 percent             |
| Energy usage           | Finite and non-negative   |
| Air quality            | 0–500                     |
| Occupancy              | Non-negative integer      |

These ranges are specific to the simulated PulseGrid dataset
and are configurable design assumptions rather than universal
sensor operating limits.

### Quarantine

Invalid records are written to rejected_telemetry with
their original payload, ingestion metadata, and a rejection reason.

The observed rejection distribution was:

| Rejection Reason         | Records |
| ------------------------ | ------: |
| Missing required field   |      26 |
| Invalid energy usage     |      12 |
| Out-of-range temperature |       8 |
| Total                    |      46 |

### Deduplication

Valid records are grouped by event_id.

Conflicting raw payloads for the same valid event ID are
checked before deduplication.

A Spark window and ROW_NUMBER() retain one occurrence
of each valid event ID according to the configured
ordering criteria.

Observed results:

- Valid records before deduplication: 715
- Event IDs with repeated occurrences: 39
- Conflicting valid event payloads: 0
- Duplicate occurrences removed: 42
- Final unique Silver events: 673

## Gold Layer

The Gold notebook creates analytics-ready Delta tables from
validated Silver telemetry.

## Historical Data Quality Monitoring

PulseGrid persists run-level data quality metrics in a
dedicated Delta table, enabling historical analysis and
operational monitoring.

### Quality Metrics Persistence

The pipeline records run identifiers, execution timestamps,
record counts, acceptance rates, rejection rates, duplicate
rates, and reconciliation metrics.

Delta MERGE supports repeatable metrics persistence when
the same stable run identifier is reused.

### Quality Thresholds

| Metric              | Configured Threshold | Observed Result | Status  |
| ------------------- | -------------------: | --------------: | ------- |
| Acceptance rate     |               >= 85% |          88.44% | PASSED  |
| Rejection rate      |                <= 5% |           6.04% | WARNING |
| Duplicate rate      |                <= 5% |           5.52% | WARNING |
| Reconciliation rate |                 100% |            100% | PASSED  |

### Pipeline Health Classification

Overall pipeline health follows the severity hierarchy:

FAILED > WARNING > UNKNOWN > HEALTHY

The observed pipeline health is WARNING because rejection
and duplicate rates exceed their configured thresholds.

Successful pipeline validation does not necessarily imply
that incoming data meets all quality expectations.

### Historical Trend Analysis

Spark window functions and LAG compare consecutive pipeline
runs to calculate percentage-point changes in:

- Acceptance rate
- Rejection rate
- Duplicate rate

The first recorded run has null previous values because
no earlier execution exists for comparison.

### Monitoring Integrity Checks

The monitoring notebook verifies:

- No duplicate pipeline run identifiers
- Exactly one latest pipeline run
- Consistent historical record counts during trend analysis

All three implemented monitoring checks passed.

### Location Metrics

Grain: One row per building, floor, and room grouping.

Metrics include:

- Total events
- Unique devices
- Average and maximum temperature
- Average humidity
- Total and average energy usage
- Average air quality
- Average and maximum occupancy

### Hourly Metrics

Grain: One row per UTC hour and room grouping.

Metrics include:

- Event count
- Average temperature
- Average humidity
- Total energy usage
- Average air quality
- Average occupancy

### Device Health

Grain: One row per device and location grouping.

Metrics include:

- Total events
- Last event timestamp
- Reference timestamp
- Average and maximum temperature
- Average energy usage
- Minutes since last event
- Temperature alert
- Online or offline status

The current device-health implementation uses the latest
timestamp in the dataset as its reference time.

It is intended for historical dataset analysis rather than
real-time availability monitoring.

Devices that have never submitted telemetry are not currently
represented in this table.

## End-to-End Pipeline Validation

The validation notebook reloads all six persistent tables
and checks the saved results.

Implemented checks include:

- Required Silver column availability
- Required-field null checks
- Silver event ID uniqueness
- Selected business-rule violations
- Quarantine rejection reason availability
- Rejected-record membership in Bronze
- Independent duplicate occurrence accounting
- Expected and actual Silver event comparison
- Bronze-to-Silver record reconciliation
- Gold aggregation group reconciliation
- Selected Gold business metric reconciliation

### Reconciliation Results

```text
Bronze records:       761

Silver records:       673
Rejected records:      46
Duplicates removed:    42

Acceptance rate:    88.44%
Rejection rate:      6.04%
Duplicate rate:      5.52%

Gold location rows:     5
Gold hourly rows:      10
Gold health rows:       5

STATUS: ALL IMPLEMENTED VALIDATION CHECKS PASSED
```

### Record Accounting

```text
Bronze = Silver + Rejected + Duplicate Occurrences

761 = 673 + 46 + 42
```

The reconciliation notebook uses Spark exceptAll() to
preserve duplicate occurrences when comparing datasets.

Gold validation also compares individual aggregation groups
rather than relying solely on total event counts.

### Local Regression Testing

The existing local Python implementation retains 29 passing
unit and integration tests.

GitHub Actions runs the local test suite. Cloud notebook
execution and validation are currently performed separately.

## Engineering Decisions

### Explicit Schema Definition

An explicit Spark schema provides predictable data types and
a consistent parsing contract for incoming telemetry.

### Spark-Native Transformations

DataFrame operations and Spark SQL expressions allow Spark
to optimize distributed processing without relying on
row-by-row Python functions.

### Delta Lake Storage

Delta tables provide transactional storage and table history.
Individual table replacements are transactional operations.

### Validation Before and After Persistence

Pre-write validation filters invalid telemetry, while
post-write validation checks the saved tables consumed
by downstream applications.

### Full-Refresh Processing

Silver and Gold tables are rebuilt from the existing source
data rather than incrementally appended.

This supports repeatable logical results when source data
and processing rules remain unchanged.

### Validation and Monitoring Separation

Pipeline validation verifies processing correctness and
source-to-target reconciliation.

Data quality monitoring evaluates whether incoming data
meets configurable operational expectations.

Separating these concerns allows quality warnings to be
identified without incorrectly classifying successful
pipeline processing as a failure.

### Run-Level Metrics Persistence

Delta MERGE prevents duplicate quality-metrics records
when a stable run identifier is reused.

## Current Limitations

- Uses simulated rather than live device telemetry.
- Bronze ingestion is an initial batch load.
- Quality thresholds are configurable project defaults rather than empirically established production thresholds.
- Historical trend analysis uses an unpartitioned Spark window, which may become a performance bottleneck as run history grows.
- Monitoring warnings do not automatically trigger external notifications.
- Notebooks are executed manually.
- Multiple table writes are separate transactions.
- Validation does not automatically prevent downstream publication.
- Not every transformed field or Gold metric is independently tested.
- Device-health metrics use a historical reference timestamp.
- Distributed processing has not yet been benchmarked at large scale.

## Future Enhancements

- Incremental and idempotent Bronze ingestion
- Delta MERGE-based Silver processing
- Structured Streaming and checkpointing
- Workflow orchestration and failure notifications
- Scheduled data quality monitoring and automated alerting
- Scalable historical quality trend analysis
- Data quality threshold calibration
- Validated table publication workflows
- Exact source filename lineage
- Device inventory integration
- Power BI dashboard integration
- Machine learning and predictive maintenance
- Large-scale performance benchmarking
