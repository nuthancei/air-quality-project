# Delhi Air Quality Monitoring System

A production-grade lakehouse data pipeline on Databricks and Delta Lake implementing the **Medallion Architecture (Bronze → Silver → Gold)** to ingest, cleanse, validate, and compute regulatory Central Pollution Control Board (CPCB) Air Quality Index (AQI) metrics across monitoring stations in Delhi, India.

---

## Table of Contents

- [Project Overview](#project-overview)
- [Data Sources & Monitoring Stations](#data-sources--monitoring-stations)
- [Architecture](#architecture)
  - [Medallion Lakehouse Model](#medallion-lakehouse-model)
  - [Unity Catalog Hierarchy](#unity-catalog-hierarchy)
- [Data Management & Data Folder Structure](#data-management--data-folder-structure)
- [Notebooks Description & Pipeline Flow](#notebooks-description--pipeline-flow)
  - [0. Setup: `setup_air_quality_catalog.py`](#0-setup-setup_air_quality_catalogpy)
  - [1. Data Upload: `00_upload_data_to_volumes.py`](#1-data-upload-00_upload_data_to_volumespy)
  - [2. Bronze Layer: `01_bronze_ingestion.py`](#2-bronze-layer-01_bronze_ingestionpy)
  - [3. Silver Layer: `02_silver_transformations.py`](#3-silver-layer-02_silver_transformationspy)
  - [4. Gold Layer: `03_gold_aqi_calculation.py`](#4-gold-layer-03_gold_aqi_calculationpy)
  - [5. Integration Tests: `04_integration_tests.py`](#5-integration-tests-04_integration_testspy)
  - [6. Databricks Job Creation: `05_create_databricks_job.py`](#6-databricks-job-creation-05_create_databricks_jobpy)
  - [7. Complete Pipeline Orchestrator: `06_run_complete_pipeline.py`](#7-complete-pipeline-orchestrator-06_run_complete_pipelinepy)
  - [8. AI/BI Dashboard Creation: `07_create_dashboard.py`](#8-aibi-dashboard-creation-07_create_dashboardpy)
- [CPCB AQI Methodology](#cpcb-aqi-methodology)
  - [Sub-Index Calculation Formula](#sub-index-calculation-formula)
  - [Pollutant Averaging Windows & Thresholds](#pollutant-averaging-windows--thresholds)
  - [Overall AQI & Dominant Pollutant Determination](#overall-aqi--dominant-pollutant-determination)
  - [CPCB AQI Breakpoints Reference](#cpcb-aqi-breakpoints-reference)
  - [AQI Categories & Color Bands](#aqi-categories--color-bands)
- [Usage & Execution Instructions](#usage--execution-instructions)
  - [Prerequisites](#prerequisites)
  - [Execution Steps](#execution-steps)
  - [Parameterization](#parameterization)
- [Data Quality & Observability](#data-quality--observability)

---

## Project Overview

Air quality in the National Capital Territory (NCT) of Delhi undergoes severe seasonal fluctuations, often reaching hazardous levels. This project establishes an automated, auditable, and idempotent data engineering pipeline designed to:

1. **Ingest raw sensor observations** continuously from Continuous Ambient Air Quality Monitoring Stations (CAAQMS).
2. **Standardize and clean timestamps, units, and values**, filtering out invalid physical anomalies and flatlined/stuck sensors.
3. **Quarantine corrupted records** to maintain zero-loss lineage and data governance.
4. **Aggregate 15-minute sensor data to hourly resolution** using strict regulatory completeness criteria.
5. **Calculate pollutant sub-indices and overall AQI** using official Indian CPCB guidelines.
6. **Produce analytical Gold datasets**, including diurnal patterns, monthly station rankings, and sensor uptime/data quality tracking.

---

## Data Sources & Monitoring Stations

Sensor data originates from public feeds provided by **OpenCity** and the **Central Pollution Control Board (CPCB)** / **Delhi Pollution Control Committee (DPCC)**.

### Target Monitoring Stations

The pipeline tracks 6 continuous ambient stations across Delhi:

| Station ID | Station Name | Agency | Latitude (°N) | Longitude (°E) | Location Description |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `anand_vihar` | Anand Vihar, DPCC | DPCC | 28.6468 | 77.3160 | East Delhi inter-state transit and transport hub |
| `ito` | ITO, CPCB | CPCB | 28.6289 | 77.2405 | Central Delhi institutional & high-traffic intersection |
| `shadipur` | Shadipur, CPCB | CPCB | 28.6515 | 77.1581 | West Delhi industrial and mixed commercial area |
| `ihbas` | IHBAS Dilshad Garden, CPCB | CPCB | 28.6811 | 77.3152 | North-East Delhi medical institute campus / residential |
| `sirifort` | Sirifort, CPCB | CPCB | 28.5504 | 77.2159 | South Delhi institutional & recreational area |
| `sri_aurobindo_marg` | Sri Aurobindo Marg, DPCC | DPCC | 28.5313 | 77.1901 | South Delhi arterial transit corridor |

### Tracked Pollutants & Measurements

The pipeline processes the 7 primary CPCB criteria pollutants alongside observation timestamps:

- **PM2.5**: Particulate Matter $\le 2.5\,\mu\text{m}$ ($\mu\text{g/m}^3$)
- **PM10**: Particulate Matter $\le 10\,\mu\text{m}$ ($\mu\text{g/m}^3$)
- **NO2**: Nitrogen Dioxide ($\mu\text{g/m}^3$)
- **NH3**: Ammonia ($\mu\text{g/m}^3$)
- **SO2**: Sulfur Dioxide ($\mu\text{g/m}^3$)
- **CO**: Carbon Monoxide ($\text{mg/m}^3$)
- **O3**: Ground-level Ozone ($\mu\text{g/m}^3$)
- **Timestamp**: Reading observation time in ISO-8601 / RFC-3339 format

---

## Architecture

### Medallion Lakehouse Model

The pipeline organizes data into Bronze, Silver, and Gold Delta Lake layers within Databricks Unity Catalog:

```
[ Raw CSV Files (Landing Volume) ]
               │
               ▼ (Databricks Auto Loader cloudFiles)
  ┌────────────────────────────────────────────────────────┐
  │ BRONZE LAYER: bronze.readings_raw                      │
  │ - Raw schema (all STRING) + rescued malformed fields   │
  │ - Audit columns: _source_file, _ingested_at            │
  └────────────────────────────┬───────────────────────────┘
                               │
               ┌───────────────┴───────────────┐
               ▼ (Unpivot, Cleanse, Validate)  ▼ (Errors & Invalids)
  ┌─────────────────────────────────────────┐  ┌─────────────────────────────────┐
  │ SILVER LAYER: silver.readings_15min     │  │ SILVER LAYER: silver.quarantine │
  │ - Normalized schema (station_id, ts...) │  │ - Unparseable timestamps        │
  │ - Quality flags (OK, STUCK, NEGATIVE...)│  │ - Malformed & corrupted rows    │
  │ - Partitioned by DATE(reading_ts)       │  └─────────────────────────────────┘
  └────────────────────┬────────────────────┘
                       ▼ (Hourly Rollup >= 3 valid readings)
  ┌─────────────────────────────────────────┐  ┌─────────────────────────────────┐
  │ SILVER LAYER: silver.readings_hourly    │  │ SILVER LAYER: silver.dim_station│
  │ - avg_value, min_value, max_value       │  │ - Station metadata & geo coords │
  │ - Partitioned by DATE(hour_start)       │  └─────────────────────────────────┘
  └────────────────────┬────────────────────┘
                       │
                       ▼ (Rolling Windows: 24h & 8h + CPCB Linear Interpolation)
  ┌──────────────────────────────────────────────────────────────────────────────┐
  │ GOLD LAYER: Analytics & Regulatory Curated Tables                            │
  │ ├── gold.aqi_breakpoints  : Official CPCB breakpoint lookup table            │
  │ ├── gold.aqi_hourly       : Hourly rolling AQI, sub-indices & dominant pol   │
  │ ├── gold.aqi_daily        : Daily max AQI summary & category                 │
  │ ├── gold.hourly_pattern   : Diurnal profile (0-23 hr) by station & pollutant │
  │ ├── gold.station_ranking  : Monthly station air quality ranks (>= 20 days)   │
  │ └── gold.data_quality     : Sensor health, expected vs valid count & % OK    │
  └──────────────────────────────────────────────────────────────────────────────┘
```

### Unity Catalog Hierarchy

All objects are managed within Unity Catalog under a parameterized catalog name (default: `air_quality`):

```
catalog: air_quality
  ├── schema: bronze
  │     ├── table: readings_raw
  │     └── volume: landing_files        (/Volumes/air_quality/bronze/landing_files)
  ├── schema: silver
  │     ├── table: dim_station
  │     ├── table: quarantine
  │     ├── table: readings_15min        (Partitioned by DATE(reading_ts))
  │     └── table: readings_hourly       (Partitioned by DATE(hour_start))
  ├── schema: gold
  │     ├── table: aqi_breakpoints
  │     ├── table: aqi_hourly            (Partitioned by DATE(hour_start))
  │     ├── table: aqi_daily             (Partitioned by DATE(date))
  │     ├── table: hourly_pattern
  │     ├── table: station_ranking
  │     └── table: data_quality
  └── schema: ops
        ├── table: column_mapping
        └── volume: checkpoints          (/Volumes/air_quality/ops/checkpoints)
```

---

## Data Management & Data Folder Structure

The project includes pre-configured station CSV data files under the `data/` directory representing the 6 target CAAQMS monitoring stations in Delhi for 2024-2025:

```
data/
├── anand_vihar_2024_25.csv
├── ito_2024_25.csv
├── shadipur_2024_25.csv
├── ihbas_2024_25.csv
├── sirifort_2024_25.csv
└── sri_aurobindo_marg_2024_25.csv
```

### Standardized CSV Schema & Headers

Each station data file follows the standard format required by the Bronze ingestion layer:

```csv
Station ID, State, City, Station Name, Timestamp, PM2.5, PM10, NO2, NH3, SO2, CO, Ozone
```

| Field Name | Description | Example Value |
| :--- | :--- | :--- |
| `Station ID` | Station identifier matching `silver.dim_station` | `anand_vihar`, `ito`, `shadipur`, `ihbas`, `sirifort`, `sri_aurobindo_marg` |
| `State` | State / National Capital Territory | `Delhi` |
| `City` | City name | `Delhi` |
| `Station Name` | Full station description and operating authority | `Anand Vihar DPCC`, `ITO CPCB` |
| `Timestamp` | Sensor observation time (15-minute resolution) | `2024-01-01 00:00:00` |
| `PM2.5` | Particulate matter $\le 2.5\,\mu\text{m}$ concentration ($\mu\text{g/m}^3$) | `185.4` |
| `PM10` | Particulate matter $\le 10\,\mu\text{m}$ concentration ($\mu\text{g/m}^3$) | `312.8` |
| `NO2` | Nitrogen Dioxide concentration ($\mu\text{g/m}^3$) | `68.2` |
| `NH3` | Ammonia concentration ($\mu\text{g/m}^3$) | `42.1` |
| `SO2` | Sulfur Dioxide concentration ($\mu\text{g/m}^3$) | `18.5` |
| `CO` | Carbon Monoxide concentration ($\text{mg/m}^3$) | `2.1` |
| `Ozone` | Ground-level Ozone concentration ($\mu\text{g/m}^3$) | `28.4` |

---

## Notebooks Description & Pipeline Flow

The solution consists of modular, idempotent Databricks notebooks located in the `notebooks/` directory. All notebooks expose a `catalog_name` widget parameter to support dynamic environments.

### 0. Setup: `setup_air_quality_catalog.py`
- Initializes the Unity Catalog database catalog (`air_quality`).
- Creates schemas: `bronze`, `silver`, `gold`, and `ops`.
- Provisions Unity Catalog Managed Volumes:
  - `/Volumes/<catalog>/bronze/landing_files`: Landing directory for incoming CSV files.
  - `/Volumes/<catalog>/ops/checkpoints`: Persistent storage for Structured Streaming checkpoints.
- All statements use `CREATE ... IF NOT EXISTS` for safe re-execution.

### 1. Data Upload: `00_upload_data_to_volumes.py`
- Exposes `catalog_name` widget parameter (default: `air_quality`).
- Discovers CSV files in the project `data/` folder.
- Copies the CSV files into the Unity Catalog managed volume `/Volumes/<catalog_name>/bronze/landing_files/` using `dbutils.fs.cp`.
- Validates successful transfer of all 6 station files and provides error tracking.

### 2. Bronze Layer: `01_bronze_ingestion.py`
- Exposes `catalog_name` widget parameter.
- **Operations Metadata (`ops.column_mapping`)**: Creates and populates the column mapping configuration table with 8 target entries (PM2.5, PM10, NO2, NH3, SO2, CO, Ozone, and Timestamp) using Delta `MERGE`.
- **Auto Loader Ingestion (`bronze.readings_raw`)**:
  - Uses Databricks Auto Loader (`cloudFiles` with format `csv`).
  - Sets `inferColumnTypes=false` to ingest all columns safely as `STRING`.
  - Captures malformed records and schema drifts into `_rescued_data`.
  - Appends audit lineage: `_source_file` (from `_metadata.file_path`) and `_ingested_at` timestamp.
  - Uses `trigger(availableNow=True)` for cost-effective micro-batch execution and records checkpoints in `ops/checkpoints/bronze_readings_raw/`.

### 3. Silver Layer: `02_silver_transformations.py`
- Exposes `catalog_name` widget parameter.
- **Station Dimension (`silver.dim_station`)**: Creates and upserts the 6 Delhi monitoring stations with official agency and latitude/longitude coordinates.
- **Quarantine Handling (`silver.quarantine`)**: Isolates records with unparseable timestamps, non-numeric values, or rescued malformed data for audit without breaking the pipeline.
- **15-Minute Standardization (`silver.readings_15min`)**:
  - Dynamically detects available pollutant columns using `ops.column_mapping`.
  - Unpivots wide sensor columns into long/narrow format (`station_id`, `reading_ts`, `pollutant`, `value`, `unit`, `quality_flag`).
  - Extracts `station_id` from source filename path or station code columns.
  - Parses timestamps into `TIMESTAMP_NTZ`.
  - Performs sensor data quality validation:
    - `MISSING`: Value is null or empty.
    - `NEGATIVE`: Value is strictly negative ($< 0$).
    - `ABOVE_RANGE`: Value exceeds physical plausibility.
    - `STUCK`: Consecutive repeated values across $\ge 3$ consecutive 15-minute readings.
    - `OK`: Valid reading passing all sanity checks.
  - Upserts into `silver.readings_15min` partitioned by `DATE(reading_ts)`.
- **Hourly Aggregation (`silver.readings_hourly`)**:
  - Groups 15-minute data by `station_id`, `hour_start`, and `pollutant`.
  - Enforces the **completeness threshold**: requires at least 3 valid observations (`quality_flag == 'OK'`) out of the 4 theoretical 15-minute intervals in an hour.
  - Aggregates `avg_value`, `min_value`, `max_value`, `reading_count`, and `valid_reading_count`.
  - Upserts into `silver.readings_hourly` partitioned by `DATE(hour_start)`.

### 4. Gold Layer: `03_gold_aqi_calculation.py`
- Exposes `catalog_name` widget parameter.
- **CPCB Breakpoints Reference (`gold.aqi_breakpoints`)**: Defines regulatory breakpoints across all 7 pollutants and all 6 standard CPCB bands (`Good`, `Satisfactory`, `Moderate`, `Poor`, `Very Poor`, `Severe`).
- **Hourly AQI & Sub-Index Calculation (`gold.aqi_hourly`)**:
  - Calculates rolling averages according to CPCB regulations:
    - **24-hour rolling average** for PM2.5, PM10, NO2, SO2, and NH3 ($\ge 16$ valid hourly readings required).
    - **8-hour rolling average** for CO and O3 ($\ge 6$ valid hourly readings required).
  - Calculates sub-indices via linear interpolation against breakpoint ranges.
  - Enforces CPCB AQI Validity Rule ($\ge 3$ pollutants with at least one PM metric).
  - Determines overall AQI as $\max(\text{sub-indices})$ and flags dominant pollutant.
- **Daily Peak AQI Summary (`gold.aqi_daily`)**, **Diurnal Profiles (`gold.hourly_pattern`)**, **Monthly Station Rankings (`gold.station_ranking`)**, and **Data Quality Tracking (`gold.data_quality`)**.

### 5. Integration Tests: `04_integration_tests.py`
- Exposes `catalog_name` widget parameter.
- Runs 7 data quality gates verifying table schemas, primary key idempotency, sub-index formulas, quarantine isolation, and completeness ratios.

### 6. Databricks Job Creation: `05_create_databricks_job.py`
- Exposes `catalog_name` and `notebook_dir` widget parameters.
- Uses Databricks REST API (Jobs 2.1) to create or update an automated multi-task Databricks workflow.

### 7. Complete Pipeline Orchestrator: `06_run_complete_pipeline.py`
- Exposes `catalog_name` and `timeout_seconds_per_step` widget parameters.
- Sequentially executes the full 7-step pipeline end-to-end:
  `00_upload_data_to_volumes` $\rightarrow$ `setup_air_quality_catalog` $\rightarrow$ `01_bronze_ingestion` $\rightarrow$ `02_silver_transformations` $\rightarrow$ `03_gold_aqi_calculation` $\rightarrow$ `04_integration_tests` $\rightarrow$ `07_create_dashboard`.
- Features real-time stage progress logging, elapsed duration metrics, error trapping with failure diagnostics, and a tabular summary report.
- Exits with structured JSON status and the deployed AI/BI Dashboard URL via `dbutils.notebook.exit`.

### 8. AI/BI Dashboard Creation: `07_create_dashboard.py`
- Exposes `catalog_name` and optional `parent_path` widget parameters.
- Uses the Databricks Lakeview Dashboards REST API (`POST /api/2.0/lakeview/dashboards`, `PATCH /api/2.0/lakeview/dashboards/{id}`) to programmatically deploy an interactive AI/BI dashboard reading directly from Gold Delta tables.
- **Visualizations (6 Analytical Views)**:
  1. **Latest AQI KPI Tiles per Station**: Station-level KPI counter cards with latest calculated AQI value, regulatory category badge, and observation date/timestamp.
  2. **Daily AQI Multi-Station Line Chart**: Multi-series line chart tracking peak AQI over time by monitoring station with regulatory CPCB color thresholds.
  3. **PM2.5 Diurnal Heatmap**: 2D heat matrix of PM2.5 concentrations mapped across hour of day (0–23) and month (1–12) to visualize traffic rush-hour spikes and winter inversion effects.
  4. **Station Ranking Bar Chart**: Comparative ranking of stations for the selected period by average daily peak AQI.
  5. **Stacked Bar Chart of Days by Dominant Pollutant**: Monthly breakdown of calendar days dominated by PM2.5, PM10, NO2, SO2, CO, O3, or NH3.
  6. **Data Quality Audit Table**: Detailed sensor telemetry table monitoring valid readings, missing counts, negative counts, stuck sensors, and `ABOVE_RANGE` counts with percentage uptime.
- **Interactive Global Filters**:
  - Station selector filter (multi-select / dropdown by `station_id`).
  - Date range filter (start and end dates for temporal scoping).
- **Observability & Error Handling**:
  - Idempotent creation/updating matching dashboard title (`Delhi Air Quality Monitoring - <catalog>`).
  - Returns dashboard URL and deployment metadata via `dbutils.notebook.exit`.
  - Determines the **overall AQI** as the maximum sub-index across valid pollutants:
    $$\text{AQI} = \max(I_{p_1}, I_{p_2}, \dots, I_{p_n})$$
  - Identifies the **dominant pollutant** responsible for the peak sub-index.
- **Daily Peak AQI Summary (`gold.aqi_daily`)**:
  - Computes daily maximum, minimum, and average AQI per station.
  - Identifies the primary dominant pollutant and assigns official AQI categories.
- **Diurnal Profiles (`gold.hourly_pattern`)**:
  - Aggregates average pollutant concentrations and AQI by station and hour of the day (0–23) to analyze diurnal traffic peaks and meteorological inversion effects.
- **Monthly Station Rankings (`gold.station_ranking`)**:
  - Computes monthly average AQI and ranks stations from cleanest to most polluted.
  - Requires a minimum of 20 valid monitored days in the calendar month to qualify for official ranking.
- **Data Quality Tracking (`gold.data_quality`)**:
  - Tracks sensor operational health by comparing expected 15-minute readings ($96 \times \text{days in month}$) against actual counts of `OK`, `MISSING`, `NEGATIVE`, `ABOVE_RANGE`, and `STUCK` readings, computing overall sensor percentage uptime.

---

## CPCB AQI Methodology

The Central Pollution Control Board (CPCB), Ministry of Environment, Forest and Climate Change (MoEFCC), Government of India, defines the National Air Quality Index (NAQI) calculation protocol.

### Sub-Index Calculation Formula

For any pollutant concentration $C$, its sub-index $I$ is calculated using linear piecewise interpolation between regulatory concentration breakpoints $[B_{lo}, B_{hi}]$ and index breakpoints $[I_{lo}, I_{hi}]$:

$$I = I_{lo} + \frac{I_{hi} - I_{lo}}{B_{hi} - B_{lo}} \times (C - B_{lo})$$

Where:
- $C$ = Pollutant concentration (truncated to nearest integer or 1 decimal place as per norm)
- $B_{hi}$ = Breakpoint concentration greater than or equal to $C$
- $B_{lo}$ = Breakpoint concentration less than or equal to $C$
- $I_{hi}$ = AQI sub-index breakpoint corresponding to $B_{hi}$
- $I_{lo}$ = AQI sub-index breakpoint corresponding to $B_{lo}$

### Pollutant Averaging Windows & Thresholds

| Pollutant | Averaging Window | Minimum Valid Hours Required | Reason / Health Context |
| :--- | :--- | :--- | :--- |
| **PM2.5** | 24-hour rolling | $\ge 16$ hours | Chronic and acute particulate inhalation |
| **PM10** | 24-hour rolling | $\ge 16$ hours | Coarse particulate exposure |
| **NO2** | 24-hour rolling | $\ge 16$ hours | Secondary aerosol & respiratory irritant |
| **SO2** | 24-hour rolling | $\ge 16$ hours | Industrial combustion byproduct |
| **NH3** | 24-hour rolling | $\ge 16$ hours | Agricultural & chemical emissions |
| **CO** | 8-hour rolling | $\ge 6$ hours | Carboxyhemoglobin formation (short-term peak) |
| **O3** | 8-hour rolling | $\ge 6$ hours | Photochemical smog (mid-day sun peaks) |

### Overall AQI & Dominant Pollutant Determination

According to CPCB protocol:
1. **Minimum Pollutant Constraint**: Overall AQI can be computed **if and only if**:
   - Total valid pollutant sub-indices $\ge 3$
   - At least one particulate matter metric is present ($\text{PM2.5 sub-index is present} \lor \text{PM10 sub-index is present}$)
2. **Formula**:
   $$\text{Overall AQI} = \max(I_{\text{PM2.5}}, I_{\text{PM10}}, I_{\text{NO2}}, I_{\text{NH3}}, I_{\text{SO2}}, I_{\text{CO}}, I_{\text{O3}})$$
3. **Dominant Pollutant**: The pollutant whose individual sub-index equals the overall AQI.

### CPCB AQI Breakpoints Reference

| AQI Category | AQI Range | PM2.5 ($\mu\text{g/m}^3$) | PM10 ($\mu\text{g/m}^3$) | NO2 ($\mu\text{g/m}^3$) | NH3 ($\mu\text{g/m}^3$) | SO2 ($\mu\text{g/m}^3$) | CO ($\text{mg/m}^3$) | O3 ($\mu\text{g/m}^3$) |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **Good** | 0 – 50 | 0 – 30 | 0 – 50 | 0 – 40 | 0 – 200 | 0 – 40 | 0.0 – 1.0 | 0 – 50 |
| **Satisfactory** | 51 – 100 | 31 – 60 | 51 – 100 | 41 – 80 | 201 – 400 | 41 – 80 | 1.1 – 2.0 | 51 – 100 |
| **Moderate** | 101 – 200 | 61 – 90 | 101 – 250 | 81 – 180 | 401 – 800 | 81 – 380 | 2.1 – 10.0 | 101 – 168 |
| **Poor** | 201 – 300 | 91 – 120 | 251 – 350 | 181 – 280 | 801 – 1200 | 381 – 800 | 10.1 – 17.0 | 169 – 208 |
| **Very Poor** | 301 – 400 | 121 – 250 | 351 – 430 | 281 – 400 | 1201 – 1800 | 801 – 1600 | 17.1 – 34.0 | 209 – 748 |
| **Severe** | 401 – 500 | 250+ | 430+ | 400+ | 1800+ | 1600+ | 34.0+ | 748+ |

### AQI Categories & Color Bands

| AQI Band | Category | Health Advisory |
| :---: | :--- | :--- |
| **0 – 50** | `Good` | Minimal health impact. |
| **51 – 100** | `Satisfactory` | Minor breathing discomfort to sensitive people. |
| **101 – 200** | `Moderate` | Breathing discomfort to people with lungs, asthma, and heart diseases. |
| **201 – 300** | `Poor` | Breathing discomfort to most people on prolonged exposure. |
| **301 – 400** | `Very Poor` | Respiratory illness on prolonged exposure. |
| **401 – 500** | `Severe` | Affects healthy people and seriously impacts those with existing diseases. |

---

## Usage & Execution Instructions

### Prerequisites

1. **Databricks Workspace** running Databricks Runtime (DBR) 13.3 LTS or higher.
2. **Unity Catalog** enabled with permissions to create catalogs, schemas, tables, and volumes.
3. Cluster configured with access to Unity Catalog (Shared or Single-User access mode).

### Execution Steps

You can run the pipeline using either the complete automated orchestrator or step-by-step.

#### Option A: End-to-End Execution (Recommended)

Run `notebooks/06_run_complete_pipeline.py`. This orchestrates all 7 stages sequentially with progress tracking, validation, and dashboard deployment:

```python
# In a Databricks Notebook or Workflow task:
dbutils.notebook.run(
    "notebooks/06_run_complete_pipeline",
    timeout_seconds=3600,
    arguments={"catalog_name": "air_quality"}
)
```

The orchestrator executes:
1. `00_upload_data_to_volumes` (copies CSVs to `/Volumes/<catalog>/bronze/landing_files/`)
2. `setup_air_quality_catalog` (initializes catalog, schemas, and volumes)
3. `01_bronze_ingestion` (Auto Loader streaming ingestion into `bronze.readings_raw`)
4. `02_silver_transformations` (standardization, validation, hourly aggregation)
5. `03_gold_aqi_calculation` (regulatory rolling averages & CPCB AQI computation)
6. `04_integration_tests` (7 quality gates and idempotency checks)
7. `07_create_dashboard` (programmatic AI/BI dashboard creation via Lakeview REST API)

#### Option B: Step-by-Step Execution

Execute the notebooks individually in Databricks:

```
Step 1: setup_air_quality_catalog.py
        └── Initializes catalog, schemas, and volumes

Step 2: 00_upload_data_to_volumes.py
        └── Uploads station CSV files from data/ to /Volumes/<catalog>/bronze/landing_files/

Step 3: 01_bronze_ingestion.py
        └── Ingests landing CSVs via Auto Loader into bronze.readings_raw

Step 4: 02_silver_transformations.py
        └── Standardizes 15-min readings, quarantines anomalies, builds hourly aggregates

Step 5: 03_gold_aqi_calculation.py
        └── Calculates CPCB rolling AQI, daily stats, diurnal patterns, rankings & data quality

Step 6: 04_integration_tests.py
        └── Runs automated tests and quality gates

Step 7: 07_create_dashboard.py
        └── Deploys AI/BI Lakeview dashboard with 6 analytical views & filters
```

#### Uploading Station Data to Volumes

To upload station data from the repository `data/` folder to the landing volume:
- **Using Databricks Notebook**: Run `notebooks/00_upload_data_to_volumes.py` with widget parameter `catalog_name`.
- **Using Databricks CLI**:
  ```bash
  databricks fs cp ./data/anand_vihar_2024_25.csv dbfs:/Volumes/air_quality/bronze/landing_files/anand_vihar_2024_25.csv
  databricks fs cp ./data/ito_2024_25.csv dbfs:/Volumes/air_quality/bronze/landing_files/ito_2024_25.csv
  databricks fs cp ./data/shadipur_2024_25.csv dbfs:/Volumes/air_quality/bronze/landing_files/shadipur_2024_25.csv
  databricks fs cp ./data/ihbas_2024_25.csv dbfs:/Volumes/air_quality/bronze/landing_files/ihbas_2024_25.csv
  databricks fs cp ./data/sirifort_2024_25.csv dbfs:/Volumes/air_quality/bronze/landing_files/sirifort_2024_25.csv
  databricks fs cp ./data/sri_aurobindo_marg_2024_25.csv dbfs:/Volumes/air_quality/bronze/landing_files/sri_aurobindo_marg_2024_25.csv
  ```

### Parameterization

Each notebook exposes a Databricks widget `catalog_name`:
- **Default value**: `air_quality`
- You can override this parameter when running multi-environment deployments (e.g., `air_quality_dev`, `air_quality_staging`, `air_quality_prod`) or in Databricks Workflows / Jobs.

---

## Data Quality & Observability

The pipeline incorporates production observability features:
- **Rescued Data Column (`_rescued_data`)**: Unmatched or unparseable columns from raw CSV files are preserved rather than dropped.
- **Quarantine Table (`silver.quarantine`)**: Invalid rows (corrupt dates, bad floats) are routed for diagnostics with failure reasons (`UNPARSEABLE_TIMESTAMP`, `NON_NUMERIC_VALUE`).
- **Sensor Stuck Detection**: Flags hardware failure when a sensor reports identical float readings across 3 consecutive 15-minute cycles.
- **Completeness Auditing (`gold.data_quality`)**: Aggregates sensor uptime monthly by comparing expected readings ($96 \times \text{days}$) against valid observations.
- **Schema Evolution & Idempotency**: All writes utilize Delta Lake `MERGE INTO` operations with primary key matching to support re-runs without duplicate records.
