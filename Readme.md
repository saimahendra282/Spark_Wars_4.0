# SparkWars 4.0 - Use Case 2: Energy Grid Analytics Platform

## Author Details

**Name:** Bejawada Sai Mahendra

---

## Documentation References

- **Setup Instructions:** Refer to **setup.md** for detailed execution steps
- **Architecture Diagrams:** Refer to **flow.md** for complete data flow visualization
- **Note:** Flow charts use Mermaid syntax. Use GitHub, VS Code with Mermaid extension, or Mermaid Live Editor for viewing.

---

##  Demo Video

**[View Demo Video (800MB)](https://drive.google.com/file/d/1nKPEDXbpkOTYPiGvc03_U77b8-dBqUe4/view?usp=drive_link)**

> **Note:** Due to the file size (800MB), the demo video has been uploaded to Google Drive for easy access. The video demonstrates the architechture explaination and notebook setup.

---

## Problem Statement Understanding

The objective is to build a Lakehouse data pipeline for an Energy Grid Analytics Platform involving:
- Ingesting data from 8 diverse sources (smart meters, substations, billing, maintenance, transformers, customers, renewable energy)
- Implementing data quality checks, CDC operations, SCD Type 2, and schema evolution handling
- Computing 66 specific metrics across Bronze, Silver, and Gold layers

For ease of implementation, I broke down the problem into 17 manageable cells, each representing one logical component.

---

## Implementation Breakdown

- **Cell 1:** Configuration - File Paths Setup
- **Cell 2:** Data Generation - Run Python Script
- **Cell 3:** Bronze Layer - Load Static Data
- **Cell 4:** Bronze Metrics - B01 to B10
- **Cell 5:** Data Quality Metrics - DQ01 to DQ10
- **Cell 6:** CDC Operations Metrics - CDC01 to CDC06
- **Cell 7:** SCD Type 2 Implementation - SCD01 to SCD06
- **Cell 8:** Schema Evolution Metrics - SE01 to SE04
- **Cell 9:** Gold Layer Smart Meter Analytics - GL01 to GL03_*
- **Cell 10:** Gold Layer Billing Analytics - BL01 to BL05_*
- **Cell 11:** Gold Layer Renewable Analytics - RN01 to RN03_*
- **Cell 12:** Predictive Maintenance Metrics - PM01 to PM06
- **Cell 13:** Monitoring & Alarm Metrics - MON01_* to MON02
- **Cell 14:** Final Submission Export
- **Cell 15:** Validation & Integrity Check
- **Cell 16:** Final Validation & Conditional Export
- **Cell 17:** Grid Risk Summary - Executive Snapshot

---

## Technical Implementation Summary

### Configuration & Data Generation
- Centralized path configuration using USERNAME variable for portability
- Automated execution of `generate_all_data.py` with seed=42 for reproducibility
- Generates 3,228 records across 7 data sources

### Bronze Layer
- Batch processing using Python file I/O + PySpark DataFrames
- Loads 8 static data sources (JSON, CSV, Parquet)
- Computes 10 ingestion metrics (B01-B10) and 10 data quality checks (DQ01-DQ10)

### Silver Layer
- **CDC Processing:** Parses operation codes (INSERT=2, UPDATE=4, DELETE=1), isolates active records
- **SCD Type 2:** Manages transformer dimension changes, expires old versions, maintains history (530 total records)

### Gold Layer
- **Smart Meter Analytics:** Energy consumption totals and regional breakdowns
- **Billing Analytics:** Revenue analysis, fraud detection, payment method distribution
- **Renewable Analytics:** Production aggregation by plant type (Solar, Wind, Hydro)
- **Predictive Maintenance:** Transformer health, aging equipment, maintenance severity analysis
- **Monitoring & Alarms:** Substation alarm categorization and breaker trip tracking

### Schema Evolution & Validation
- Handles incremental schema changes (new columns in files 3-5)
- Validates all 66 metrics with integrity checks
- Conditional export: valid → submission_template.csv, invalid → out_sub_invalid_submission.csv

---

## Extra Work Done (Beyond Requirements)

### 1. Dynamic Path Configuration
- Single USERNAME variable manages all file paths
- Eliminates hardcoded paths, improves portability

### 2. Automated Data Generation
- Integrated script execution within notebook using subprocess
- Single-click workflow from data generation to metric computation

### 3. Validation Framework
- Comprehensive checks: metric count, task_id completeness, section accuracy
- Conditional export: valid → submission_output.csv, invalid → out_sub_invalid_submission.csv
- Executive risk summary dashboard for key grid health indicators

### 4. Documentation & Sharing
- Markdown cell with setup guide, troubleshooting, folder structure
- Enables seamless knowledge transfer

### 5. Enhanced Logging
- Detailed progress indicators and verification steps
- Improves debugging and transparency

---

## Submission Contents

- **Sai_Mahendra_02.ipynb** - Complete notebook implementation
- **Sai_Mahendra_02.html** - HTML export for offline review
- **generate_all_data.py** - Official data generation script
- **setup.md** - Detailed setup and execution guide
- **flow.md** - Architecture diagrams and data flow visualization
- **Readme.md** - This file

---

