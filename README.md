# Azure Databricks Medallion Pipeline — Healthcare Domain

End-to-end Azure data engineering pipeline that incrementally ingests an on-premise SQL Server healthcare database into a **Bronze → Silver → Gold Medallion Architecture** using Azure Data Factory and Databricks, with **SCD Type 1** applied at the Gold layer via Delta Lake.

![Architecture](architecture.png)

## Overview

The source system is the `GeneralHospital` SQL Server database, hosted on an Azure Windows VM to simulate a real on-premise environment. Azure Data Factory uses a **Self-Hosted Integration Runtime (SHIR)** to reach the VM, applies a **watermark + audit pattern** for incremental loads, and lands raw data in ADLS Gen2. Databricks notebooks then validate, clean, and promote the data through Silver (Parquet, Unity Catalog Volumes) and Gold (Delta Lake tables) layers.

| | |
|---|---|
| **Source** | GeneralHospital (SQL Server 2022, on Azure VM) |
| **Orchestration** | Azure Data Factory — incremental load, watermark + audit logging |
| **Bronze** | Date-partitioned CSV in ADLS Gen2 (`YY/MM/DD/HH/mm`) |
| **Silver** | Cleaned/standardised Parquet in Databricks Volumes (Unity Catalog) |
| **Gold** | Delta Lake tables — SCD Type 1 via `MERGE` |
| **Tables** | Accounts, Departments, Encounters, Hospitals, Patients |
| **Security** | Service Principal auth, secrets via Azure Key Vault + Databricks Secret Scope |

## Pipeline Flow

1. **ADF — `PL_Incremental_GeneralHospital`**: reads the watermark table, loops through all 5 source tables, copies new/changed rows to ADLS Gen2 Bronze, then updates the watermark and writes an audit log entry per table.
2. **Databricks `01_connectivity`**: authenticates to ADLS Gen2 via Service Principal (credentials pulled from Key Vault). Reused by every other notebook via `%run`.
3. **Databricks `02_validation`**: null, duplicate, format, date, and referential-integrity checks on the Bronze data before it's trusted downstream.
4. **Databricks `03_silver_transformation`**: type casting, deduplication, and column-name standardisation (Delta Lake doesn't allow spaces or `$` in column names); writes Parquet to Silver Volumes.
5. **Databricks `04_gold_scd_type1`**: deduplicates on `master_patient_id` and applies an SCD Type 1 `MERGE` into the Gold Delta table — verified end-to-end by updating a patient's city in SQL Server and confirming the change flowed through to Gold.
6. **Databricks `05_manual_sales_analysis`**: a supplementary PySpark DataFrame simulating hospital supply sales (revenue, cost, profit margin) against real hospital names from the dataset, written to a Gold Delta table.

## Repository Structure

```
├── architecture.png                  # End-to-end architecture diagram
├── adf/                               # Exported ADF pipeline (PL_Incremental_GeneralHospital)
│   └── PL_Incremental_GeneralHospital_support_live/
├── notebooks/                         # Databricks PySpark notebooks (01–05)
├── docs/Project2_Documentation.pdf    # Full write-up: setup, SQL DDL, MERGE logic, challenges
└── screenshots/                       # Pipeline runs, SCD before/after, Unity Catalog, SHIR, etc.
```

## Key Engineering Decisions

- **Watermark + audit pattern**: every table tracks its own `last_loaded_value`, and every run is logged with row counts, run ID, and status — giving full incremental-load traceability without a metadata framework.
- **SCD Type 1 via Delta `MERGE`**: `whenMatchedUpdateAll()` / `whenNotMatchedInsertAll()`, with a `row_number()` window deduplication step beforehand to avoid Delta Lake's "multiple source rows matched the same target row" error.
- **Column standardisation at Silver**: a `rename_columns()` helper strips spaces and `$` and lowercases column names, since Delta Lake rejects special characters.
- **No hardcoded credentials**: Service Principal client ID/secret/tenant are stored in Azure Key Vault and surfaced to Databricks only through a Secret Scope.

See [`docs/Project2_Documentation.pdf`](docs/Project2_Documentation.pdf) for full infrastructure setup, SQL DDL for the watermark/audit tables and stored procedures, ADF expression reference, and the challenges/resolutions log.

## Tech Stack

Azure Data Factory · Azure SQL / SQL Server · Self-Hosted Integration Runtime · Azure Data Lake Storage Gen2 · Azure Databricks · PySpark · Delta Lake · Unity Catalog · Azure Key Vault

---
**Author:** Shrey Parmar
