# Vehicle Telemetry ETL Pipeline

A production-style **Apache Spark (PySpark)** data pipeline that ingests, validates and transforms simulated vehicle sensor data — inspired by real-world automotive telemetry workflows.

## Overview

```
raw CSV (sensor logs)
      ↓
  [Ingest]  → enforce schema, parse timestamps
      ↓
  [Validate] → null check · duplicate detection · outlier flagging
      ↓
  [Transform] → clean · round · enrich · aggregate
      ↓
  Parquet (partitioned by date & channel)
```

## Features

- **Schema enforcement** on ingest — catches malformed records early
- **Data quality module** with three independent checks:
  - Null / missing sensor reads
  - Duplicate events (same vehicle + timestamp + channel)
  - Physical outliers (values outside realistic sensor bounds)
- **ETL transformation** — cleaned records + daily aggregates (avg / min / max per vehicle & channel)
- **Partitioned Parquet output** — ready for downstream analytics or a data lakehouse

## Project Structure

```
vehicle-telemetry-pipeline/
├── data/
│   └── generate_data.py      # synthetic data generator
├── src/
│   ├── pipeline.py           # Spark ETL logic
│   └── data_quality.py       # DQ checks
├── output/                   # generated Parquet files (git-ignored)
├── main.py                   # entry point
├── requirements.txt
└── README.md
```

## Quick Start

```bash
# 1. Install dependencies
pip install -r requirements.txt

# 2. Run the full pipeline
python main.py
```

Expected output:
```
Step 1 — Generating synthetic telemetry data...
Generated 5153 records → data/raw_telemetry.csv

Step 2 — Running ETL pipeline...
Ingested 5153 raw records.

=============================================
  DATA QUALITY REPORT
=============================================
  Total records   :   5153
  Null values     :    206  (4.0%)
  Duplicates      :    309  (6.0%)
  Outliers        :    154  (3.0%)
  Valid records   :   4484  (87.0%)
=============================================

Writing outputs...
  Cleaned records written → output/clean_telemetry/
  Aggregates written      → output/daily_aggregates/
```

## Tech Stack

| Layer | Technology |
|---|---|
| Processing | Apache Spark 3.5 (PySpark) |
| Data format | CSV (input) · Parquet (output) |
| Language | Python 3.10+ |
| Packaging | pip / requirements.txt |

## Background

This project demonstrates core data engineering skills relevant to large-scale automotive and IoT telemetry use cases — including pipeline reliability, data quality automation, and structured output for analytics consumption.
