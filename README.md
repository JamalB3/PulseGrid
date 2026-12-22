# ⚡ PulseGrid

### AI-Assisted IoT Operations & Data Platform

PulseGrid is a production-inspired IoT data engineering platform
for simulating, processing, and analyzing telemetry from connected
devices across smart buildings.

The platform implements a Bronze → Silver → Gold Medallion
architecture through both a local Python pipeline and a distributed
Databricks lakehouse using Apache Spark, Delta Lake, and Unity Catalog.

Its long-term goal is to provide an AI-assisted operations center
capable of detecting anomalies, predicting equipment failures,
analyzing energy consumption, and supporting operational decisions.

> **Project Status:** Active development — local and Databricks
> batch-processing pipelines implemented and validated.
> Historical data quality monitoring and pipeline health
> classification implemented. Power BI dashboards are in
> development, with machine learning integration planned.

---

## Project Highlights

| Metric                         |     Result |
| ------------------------------ | ---------: |
| Raw IoT events ingested        |        761 |
| Validated unique events        |        673 |
| Invalid events quarantined     |         46 |
| Duplicate occurrences removed  |         42 |
| Final acceptance rate          |     88.44% |
| Persistent Delta tables        |          7 |
| Local automated tests          | 29 passing |
| Data quality monitoring checks |  3 passing |
| Pipeline reconciliation rate   |       100% |
| Overall data quality health    |    WARNING |

The Databricks pipeline successfully passed its implemented
end-to-end data quality and reconciliation checks using simulated
IoT telemetry.

---

## Why PulseGrid?

Modern smart buildings generate telemetry from temperature,
humidity, occupancy, air-quality, and energy sensors.

PulseGrid transforms these raw readings into structured,
analytics-ready datasets that can support facility monitoring,
energy analysis, and future predictive maintenance.

The project explores the engineering required before machine
learning can be effectively applied, including ingestion,
validation, storage, distributed processing, and analytics.

---

## Architecture

```mermaid
flowchart TD
    A[IoT Device Simulator] --> B[Raw JSONL Telemetry]
    B --> C[Bronze Layer]
    C --> D[Schema and Business Rule Validation]
    D --> E[Rejected Event Quarantine]
    D --> F[Deduplication]
    F --> G[Silver Layer]
    G --> H[Gold Analytics]
    H --> I[Location Metrics]
    H --> J[Hourly Metrics]
    H --> K[Device Health]
    I --> L[BI Dashboards - Planned]
    J --> L
    K --> L
    G --> M[Machine Learning - Planned]
    M --> N[AI Operations Assistant - Planned]
```

PulseGrid supports two processing implementations:

| Layer      | Local Pipeline        | Databricks Lakehouse                   |
| ---------- | --------------------- | -------------------------------------- |
| Bronze     | JSONL files           | Delta table containing raw payloads    |
| Silver     | Validated Parquet     | Validated and deduplicated Delta table |
| Quarantine | Rejected JSONL events | Rejected telemetry Delta table         |
| Gold       | Aggregated Parquet    | Three analytics-ready Delta tables     |
| Processing | Python and Pandas     | Apache Spark and PySpark               |
| Validation | Pytest                | PySpark assertions and reconciliation  |

---

## Current Features

### IoT Simulation

- Configuration-driven device simulation
- Multi-floor smart-building environment
- Temperature, humidity, energy, air-quality, and occupancy telemetry
- Unique event identifiers and UTC timestamps
- Controlled anomaly and duplicate-event generation

### Data Engineering

- Bronze, Silver, and Gold Medallion architecture
- Explicit telemetry schema validation
- Required-field and sensor-range validation
- Invalid-event quarantine with rejection reasons
- Event-level deduplication
- Data lineage metadata
- Parquet and Delta Lake storage
- Distributed PySpark transformations
- UTC timestamp normalization

### Analytics

- Building and room-level metrics
- Hourly telemetry aggregations
- Energy-consumption metrics
- Device-health monitoring
- Temperature alerts
- Historical device inactivity detection

### Engineering and Reliability

- Centralized configuration
- Modular pipeline architecture
- Structured console and file logging
- Automated unit and integration testing
- GitHub Actions continuous integration
- Source-to-target data reconciliation
- Persisted-table validation
- Persistent pipeline quality metrics
- Parameterized pipeline run identifiers
- Idempotent quality-metrics writes using Delta MERGE
- Configurable data quality thresholds
- Severity-based pipeline health classification
- Historical quality trend analysis using Spark window functions

---

## Databricks Lakehouse

The Databricks implementation extends PulseGrid's local pipeline
into a distributed lakehouse using Apache Spark, Delta Lake,
and Unity Catalog.

### Pipeline Validation Results

| Validation Check                       | Observed Result |
| -------------------------------------- | --------------- |
| Required Silver columns                | Passed          |
| Required-field null validation         | Passed          |
| Duplicate Silver event IDs             | 0               |
| Tested Silver business-rule violations | 0               |
| Missing quarantine rejection reasons   | 0               |
| Missing Silver events                  | 0               |
| Unexpected Silver events               | 0               |
| Gold aggregation reconciliation        | Passed          |
| Selected Gold business metrics         | Passed          |

All 761 Bronze records were accounted for:

761 raw events = 673 accepted + 46 rejected + 42 duplicate copies

### Data Quality Monitoring

PulseGrid persists pipeline quality metrics in a dedicated
Delta table, enabling historical comparisons and operational
monitoring across recorded pipeline runs.

Each recorded run is evaluated against configurable quality
thresholds.

| Quality Metric      | Threshold | Observed Result | Status  |
| ------------------- | --------: | --------------: | ------- |
| Acceptance rate     |    >= 85% |          88.44% | PASSED  |
| Rejection rate      |     <= 5% |           6.04% | WARNING |
| Duplicate rate      |     <= 5% |           5.52% | WARNING |
| Reconciliation rate |      100% |            100% | PASSED  |

The overall pipeline health is classified using the following
severity hierarchy:

FAILED > WARNING > UNKNOWN > HEALTHY

Historical trend analysis uses Spark window functions and LAG
to calculate percentage-point changes in acceptance, rejection,
and duplicate rates between consecutive recorded runs.

Delta MERGE prevents duplicate quality-metrics records when
a stable pipeline run identifier is reused.

Pipeline validation and data quality monitoring are treated
as separate concerns: a pipeline can successfully process
and reconcile its data while still producing quality warnings.

For notebook execution instructions, table definitions,
implementation details, and current limitations, see the
[Databricks Integration Documentation](databricks/README.md).

---

## Technology Stack

### Implemented

| Technology             | Purpose                                       |
| ---------------------- | --------------------------------------------- |
| Python                 | Simulation, processing, and application logic |
| SQL                    | Data querying and table management            |
| Pandas                 | Local telemetry transformation                |
| Apache Spark / PySpark | Distributed data processing                   |
| Databricks             | Cloud lakehouse environment                   |
| Delta Lake             | Transactional table storage                   |
| Unity Catalog          | Data organization and governance              |
| PyArrow / Parquet      | Columnar storage                              |
| JSON / JSONL           | Configuration and raw telemetry               |
| Pytest                 | Automated testing                             |
| Git / GitHub           | Version control and collaboration             |
| GitHub Actions         | Continuous integration                        |

### Planned

- Power BI
- Azure IoT Hub
- Azure Data Lake Storage
- Docker
- Machine learning and predictive maintenance
- AI-assisted operational recommendations

---

## Project Structure

```text
PulseGrid/
├── .github/
│   └── workflows/
├── config/
│   ├── buildings.json
│   ├── device_templates.json
│   └── simulation.json
├── data/
│   ├── bronze/
│   ├── silver/
│   └── gold/
├── databricks/
│   ├── notebooks/
│   │   ├── 00_setup.py
│   │   ├── 01_bronze_ingestion.py
│   │   ├── 02_silver_processing.py
│   │   ├── 03_gold_analytics.py
│   │   ├── 04_pipeline_validation.py
│   │   └── 05_data_quality_monitoring.py
│   └── README.md
├── logs/
├── src/
│   ├── analytics/
│   ├── core/
│   ├── generator/
│   └── processing/
├── tests/
├── .gitignore
├── pytest.ini
├── README.md
└── requirements.txt
```

---

## Telemetry Schema

| Field          | Description                       |
| -------------- | --------------------------------- |
| `event_id`     | Unique telemetry event identifier |
| `device_id`    | Unique sensor identifier          |
| `building_id`  | Building identifier               |
| `building`     | Building name                     |
| `floor`        | Floor number                      |
| `room_id`      | Room identifier                   |
| `room`         | Room name                         |
| `room_type`    | Type of monitored space           |
| `timestamp`    | UTC event timestamp               |
| `temperature`  | Temperature reading in Fahrenheit |
| `humidity`     | Relative humidity                 |
| `energy_usage` | Simulated energy consumption      |
| `air_quality`  | Simulated air-quality reading     |
| `occupancy`    | Detected number of occupants      |

---

## Getting Started

### Prerequisites

- Python 3.13+
- Git

The local pipeline can run independently of Databricks.

### Clone the Repository

```bash
git clone https://github.com/JamalB3/PulseGrid.git
cd PulseGrid
```

### Create a Virtual Environment

```bash
python3 -m venv .venv
source .venv/bin/activate
```

### Install Dependencies

```bash
pip install -r requirements.txt
```

### Generate IoT Telemetry

```bash
PYTHONPATH=src python -m generator.device_simulator
```

Press Control + C when enough telemetry has been generated.

Raw telemetry is written to the local Bronze layer.

### Execute the Local Pipeline

```bash
PYTHONPATH=src python -m core.pipeline_runner
```

The pipeline validates telemetry, removes duplicates, quarantines
invalid records, and generates analytics-ready Gold datasets.

Application logs are written to the console and:

```text
logs/pulsegrid.log
```

### Execute the Databricks Pipeline

Follow the
[Databricks Integration Documentation](databricks/README.md).

---

## Automated Testing

PulseGrid currently has 29 passing local Pytest tests covering:

- Device configuration and loading
- Telemetry generation
- Event identifier uniqueness
- Configured sensor ranges
- Controlled anomaly generation
- Original-event preservation during anomaly injection
- Silver validation and deduplication
- Bronze-to-Silver integration
- Gold location and hourly aggregations
- Device-health calculations
- Temperature-alert detection

Run the test suite:

```bash
python -m pytest -v
```

GitHub Actions provides continuous integration for the local test
suite. Databricks validation is executed separately through
the pipeline validation notebook.

---

## Engineering Decisions

### Medallion Architecture

Separating raw, validated, and analytics-ready data preserves
the original telemetry while improving its quality and usability
at each processing stage.

### Configuration-Driven Design

Building layouts, simulation settings, and device behavior are
maintained outside application logic to improve flexibility.

### Data Quality and Quarantine

Invalid records are preserved with rejection reasons rather
than silently discarded. This supports auditing, debugging,
and investigation of recurring sensor problems.

### Event-Level Deduplication

Telemetry is deduplicated using event_id rather than device_id,
preserving legitimate historical readings from each device.

### Delta Lake

The Databricks implementation uses Delta tables for transactional
storage, table history, and reliable batch table replacement.

### Data Reconciliation

The validation notebook checks record accounting, event identity,
aggregation groups, and selected business metrics after data
has been persisted.

### Batch Processing

The current Databricks implementation uses an initial Bronze
load followed by full-refresh Silver and Gold processing.
Incremental ingestion and MERGE-based processing remain
future enhancements.

---

## Roadmap

### Phase 1 — Data Engineering Foundation

- [x] IoT telemetry simulator
- [x] Bronze raw-data layer
- [x] Silver validation and deduplication
- [x] Gold analytics
- [x] Configuration-driven device generation
- [x] Structured logging
- [x] Pipeline runner
- [x] Automated testing

### Phase 2 — Platform Engineering

- [x] GitHub Actions continuous integration
- [x] Batch data-quality reporting
- [ ] Docker containerization
- [ ] Workflow orchestration
- [ ] Automated alerting
- [x] Persistent pipeline quality metrics
- [x] Configurable quality thresholds
- [x] Pipeline health classification
- [x] Historical data quality monitoring
- [ ] Failed-run metrics persistence

### Phase 3 — Distributed Processing and Cloud

- [x] Databricks lakehouse integration
- [x] Apache Spark processing
- [x] Delta Lake tables
- [x] Unity Catalog integration
- [x] End-to-end pipeline reconciliation
- [ ] Incremental and streaming ingestion
- [x] Delta MERGE for pipeline quality metrics
- [ ] Incremental telemetry processing using Delta MERGE
- [ ] Large-scale performance testing
- [ ] Azure IoT Hub ingestion
- [ ] Azure Data Lake Storage integration

### Phase 4 — Visualization

- [ ] Power BI operations dashboard
- [ ] Building and room drill-down
- [ ] Energy-consumption analysis
- [ ] Device-health visualization
- [ ] Alert monitoring

### Phase 5 — Machine Learning and AI

- [ ] Anomaly detection
- [ ] Energy forecasting
- [ ] Predictive maintenance
- [ ] Explainable predictions
- [ ] AI-assisted operational recommendations

---

## Author

**Jamal Bradshaw**

B.S. in Computer Science

M.S. in Applied AI & IoT — Florida International University
(In Progress)

Microsoft Certified: Azure Data Fundamentals (DP-900)

Microsoft Certified: Azure AI Fundamentals (AI-900)

- [Portfolio](https://jamalb3.github.io/)
- [GitHub](https://github.com/JamalB3)
