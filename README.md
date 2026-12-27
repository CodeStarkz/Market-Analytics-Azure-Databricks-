![Market Analytics Lakehouse Architecture](./images/market_analytics_architecture.svg)

*Figure: End-to-end architecture - sources, ingestion, Bronze / Silver / Gold layers, audit-watermark control, monitoring and consumption. Image file: `images/market_analytics_architecture.svg`.*

# Market Analytics Lakehouse - Project README

End-to-end Databricks lakehouse that ingests daily agricultural market pricing data (Indian mandi prices) and reference master data from Azure sources, lands it in a **Bronze** layer on ADLS Gen2, cleans and types it into a **Silver** Delta table, and models it into a **Gold** star schema (dimensions + fact) for reporting. All loads are incremental and audited through a process-run log table.

| Item | Value |
| --- | --- |
| Owner | Abhishek Singh (arya651999@gmail.com) |
| Unity Catalog | `market-analytics-catalog` |
| Storage account | `stoageformarketanalytics` (ADLS Gen2, container `bronze`) |
| Compute | Serverless (notebooks and job) |
| Orchestration | Lakeflow Job `Daily_Ingestion_HTTP_Price_Analytics` (every 2 hours) |
| Last README update | 2026-12-26 |

## Table of Contents
1. Architecture Overview
2. Workspace Folder Structure
3. Data Sources
4. Unity Catalog Objects (Schemas and Tables)
5. One-Time Setup (DDL Queries)
6. Ingestion Layer (Source to Bronze)
7. Transformation Layer (Bronze to Silver)
8. Gold Layer (Reporting Star Schema)
9. Incremental Load and Audit Framework
10. Orchestration (Lakeflow Job)
11. Monitoring and Alerts
12. How to Run the Project
13. Current Status, Known Issues and Recommendations
14. Roadmap / Next Steps

## 1. Architecture Overview

The project follows the **Medallion Architecture** (Bronze -> Silver -> Gold).


**Key design principles**
* Bronze keeps raw data as strings (schema-on-read, no data loss).
* Silver applies data types, date parsing and audit columns (`LAKEHOUSE_INSERTED_DATE`, `LAKEHOUSE_UPDATED_DATE`).
* Gold holds conformed dimensions with running surrogate IDs and a fact table keyed by those IDs.
* Incremental processing uses a **watermark** pattern: each process reads only rows newer than its last successful run recorded in `deltalakehouserun`.

## 2. Workspace Folder Structure

Root: `/Users/arya651999@gmail.com`

| Path | Type | Purpose |
| --- | --- | --- |
| `README_Market_Analytics_Lakehouse` | Notebook | This document |
| `prerequisite_single_run` | SQL query | Creates `process_run_logs` schema and `deltalakehouserun` audit table (run once) |
| `bronze_layer_table` | SQL query | Creates `bronze` schema and external CSV table `bronze.daily_pricing` |
| `delta_table_silver` | SQL query | Creates `silver` schema and Delta table `silver.daily_pricing_silver` |
| `gold_layer` | SQL query | Creates `gold` schema with all dimension and fact tables |
| `Ingestion/capturing-dailydata-HTTP` | Notebook | Production ingest of daily pricing CSV from HTTP into Bronze (used by job) |
| `Ingestion/capturing-dailydata-HTTP_cloned` | Notebook | Dev/test copy of the ingest notebook (not used by job) |
| `Ingestion/Ingest-Price-ReferenceDB-datasource` | Notebook | Parameterised JDBC ingest of reference master data into Bronze (JSON) |
| `Transformations/Trasnsformation_01_csv_to_DeltaTable` | Notebook | Bronze -> Silver incremental load with type casting |
| `Transformations/New Notebook 2026-12-26 03:20:00` | Notebook | Work-in-progress: Silver -> Gold dimension load (`REPORTING_DIM_STATE_GOLD`) |
| `databricks_lakehouse_monitoring/...process_run_log/` | Dashboard | Auto-generated Lakehouse Monitoring dashboard for `process_run_log` |
| `Drafts/New Alert 2026-12-22 01:12:44` | Alert (draft) | SQL alert draft |

## 3. Data Sources

### 3.1 Daily Market Pricing (HTTP CSV)
* **Location:** `https://retailpricing.blob.core.windows.net/labs/lab1/PW_MW_DR_<ddMMyyyy>.csv` (one file per pricing day, e.g. `PW_MW_DR_01012023.csv`).
* **Format:** CSV with header.
* **Grain:** one row per pricing date x state x market x product x variety.

| Column | Description | Raw type (pandas) |
| --- | --- | --- |
| `DATE_OF_PRICING` | Pricing date (`dd/MM/yyyy`) | string |
| `ROW_ID` | Source row identifier | long |
| `STATE_NAME` | Indian state | string |
| `MARKET_NAME` | Market (mandi) name | string |
| `PRODUCTGROUP_NAME` | Product group (e.g. Fruits, Vegetables) | string |
| `PRODUCT_NAME` | Commodity name | string |
| `VARIETY` | Commodity variety | string |
| `ORIGIN` | Origin code (e.g. `NR`) | string |
| `ARRIVAL_IN_TONNES` | Arrival quantity in tonnes | string |
| `MINIMUM_PRICE` | Minimum price | string |
| `MAXIMUM_PRICE` | Maximum price | string |
| `MODAL_PRICE` | Most frequent (modal) price | double |

### 3.2 Reference Master Data (Azure SQL Database)
* **Server / DB:** `asqludacoursesserver.database.windows.net` / `asqludacourses`, read via Spark JDBC (SQL Server driver).
* **Tables (schema `masterdata`):** `market_address`, `country_profile`, `domestic_product_codes`, `exchange_rates`, `global_item_codes`.
* Landed as JSON (full overwrite) in the Bronze container, one folder per table.

## 4. Unity Catalog Objects (Schemas and Tables)

Catalog: `market-analytics-catalog` (note: the hyphenated name must always be quoted with backticks).

| Schema | Table | Type / Format | Description | Rows (2026-12-26) |
| --- | --- | --- | --- | --- |
| `bronze` | `daily_pricing` | External / CSV | Raw daily pricing, all columns as string, plus `arriving_time` and `ingested_time` timestamps | 978,652 |
| `silver` | `daily_pricing_silver` | Managed / Delta | Typed and cleaned pricing data with lakehouse audit columns | 154,524 |
| `silver` | `reporting_dim_state_stage_1` | Managed / Delta | Staging table: distinct new state names for the state dimension load | - |
| `gold` | `reporting_dim_date_gold` | Managed / Delta | Date dimension (`CALENDAR_DATE`, `DATE_ID`) | 0 |
| `gold` | `reporting_dim_state_gold` | Managed / Delta | State dimension (`STATE_NAME`, `STATE_ID`) | 0 |
| `gold` | `reporting_dim_market_gold` | Managed / Delta | Market dimension (`MARKET_NAME`, `MARKET_ID`) | 0 |
| `gold` | `reporting_dim_product_gold` | Managed / Delta | Product dimension (`PRODUCTGROUP_NAME`, `PRODUCT_NAME`, `PRODUCT_ID`) | 0 |
| `gold` | `reporting_dim_variety_gold` | Managed / Delta | Variety dimension (`VARIETY`, `VARIETY_ID`) | 0 |
| `gold` | `reporting_fact_daily_pricing_gold` | Managed / Delta | Fact table with dimension IDs and price/arrival measures | 0 |
| `process_run_logs` | `deltalakehouserun` | Managed / Delta | Audit and watermark table for every process run | 85 |
| `process_run_logs` | `process_run_log` | Managed / Delta | Monitored log table (Lakehouse Monitoring) | 0 |
| `process_run_logs` | `process_run_log_profile_metrics` / `_drift_metrics` | Managed / Delta | Metric tables generated by Lakehouse Monitoring | - |

### 4.1 Silver schema: `silver.daily_pricing_silver`
| Column | Type | Derivation from Bronze |
| --- | --- | --- |
| `DATE_OF_PRICING` | string (stores date value) | `to_date(DATE_OF_PRICING, 'dd/MM/yyyy')` |
| `ROW_ID` | int | `CAST(ROW_ID AS INT)` |
| `STATE_NAME`, `MARKET_NAME`, `PRODUCTGROUP_NAME`, `PRODUCT_NAME`, `VARIETY`, `ORIGIN` | string | as-is |
| `ARRIVAL_IN_TONNES` | decimal(10,2) | `try_cast` |
| `MINIMUM_PRICE`, `MAXIMUM_PRICE` | decimal(36,2) | `try_cast` |
| `MODAL_PRICE` | decimal(36,2) | `cast` |
| `LAKEHOUSE_INSERTED_DATE` | timestamp | `current_timestamp()` |
| `LAKEHOUSE_UPDATED_DATE` | timestamp | `current_timestamp()` |

### 4.2 Gold fact: `gold.reporting_fact_daily_pricing_gold`
`DATE_ID`, `STATE_ID`, `MARKET_ID`, `PRODUCT_ID`, `VARIETY_ID`, `ROW_ID` (bigint) | `ARRIVAL_IN_TONNES` decimal(18,2) | `MINIMUM_PRICE`, `MAXIMUM_PRICE`, `MODAL_PRICE` decimal(36,2) | `lakehouse_inserted_date`, `lakehouse_updated_date` timestamp.

### 4.3 Audit table: `process_run_logs.deltalakehouserun`
| Column | Type | Meaning |
| --- | --- | --- |
| `process_name` | string | `daily_pricing_ingest`, `daily_price_silver`, `reportingDimensionTableLoad`, ... |
| `process_start_time` | timestamp | Start time (for Silver: max `LAKEHOUSE_UPDATED_DATE` loaded = watermark) |
| `process_end_time` | timestamp | End time |
| `date_in_file` | date | Pricing date contained in the ingested file |
| `process_duration` | double | Duration in seconds |
| `processed_date` | date | Run date |
| `process_status` | string | `Success` / `success` |

## 5. One-Time Setup (DDL Queries)

Run these saved SQL queries once, in this order, before the first pipeline run:

1. **`prerequisite_single_run`** - creates schema `process_run_logs` and table `deltalakehouserun`.
2. **`bronze_layer_table`** - creates schema `bronze` and the external CSV table `bronze.daily_pricing` over `abfss://bronze@stoageformarketanalytics.dfs.core.windows.net/daily-pricing/csv` (`delimiter ','`, `header true`).
 * The table was later extended with `arriving_time` and `ingested_time` timestamp columns (column 13 of the CSV is the ingest timestamp written by the ingestion notebook and maps positionally to `arriving_time`).
3. **`delta_table_silver`** - creates schema `silver` and Delta table `silver.daily_pricing_silver`. Warning: it contains `DROP TABLE IF EXISTS`, so rerunning it wipes Silver.
4. **`gold_layer`** - creates schema `gold` and the 5 dimension tables plus the fact table. Warning: it also drops and recreates every Gold table.

**Prerequisites**
* Unity Catalog external location / storage credential granting access to the `stoageformarketanalytics` ADLS Gen2 account.
* Network access from serverless compute to the Azure Blob HTTP source and the Azure SQL server.

## 6. Ingestion Layer (Source to Bronze)

### 6.1 `Ingestion/capturing-dailydata-HTTP`
**Purpose:** download one daily pricing CSV from HTTP and append it to the Bronze folder, then write an audit row.

**Widgets / parameters**
| Widget | Default | Description |
| --- | --- | --- |
| `source_file_url` | - | HTTP URL of the CSV file |
| `source_sink_layer` | - | Bronze ABFSS path (`.../daily-pricing/csv`) |
| `process_name` | `daily_pricing_ingest` | Name written to the audit log |
| `date_in_file` | derived | Mode of `DATE_OF_PRICING` in the file |
| `current_run_date` | today | Processing date |
| `next_expected_date_in_file` | derived | `max(date_in_file) + 1`, used to compute the next file to fetch |

**Steps**
1. Capture `process_start_time` and initialise widgets.
2. Read the CSV with `pandas.read_csv(source_file_url)`.
3. Derive `date_in_file` as the most frequent `DATE_OF_PRICING`.
4. Convert to a Spark DataFrame and add `ingested_time = now()`.
5. Write to Bronze with `mode("append")`, CSV with header.
6. Compute duration and insert an audit row into `deltalakehouserun` (`date_in_file` parsed as `MM/dd/yyyy`).
7. Compute `next_expected_date_in_file` (`max(date_in_file) + 1`, format `MM/dd/yyyy`) and expose it as a widget.

### 6.2 `Ingestion/Ingest-Price-ReferenceDB-datasource`
**Purpose:** generic, parameterised copy of one Azure SQL reference table to Bronze as JSON.

| Widget | Example | Description |
| --- | --- | --- |
| `source_table_name` | `masterdata.market_address` | Source table read through JDBC |
| `pricing_reference_sink_layensme` | `bronze` | Target ADLS container |
| `reference_sink_storagename` | `stoageformarketanalytics` | Storage account |
| `sink_folder_name` | `market_address` | Target folder |

**Steps:** build JDBC URL -> `spark.read.format("jdbc")` -> build `abfss://<container>@<account>.dfs.core.windows.net/<folder>` -> write JSON with `mode("overwrite")`.

### 6.3 `Ingestion/capturing-dailydata-HTTP_cloned`
Development copy of 6.1 (overwrite mode, debug prints, inline DDL). Not referenced by the job.

## 7. Transformation Layer (Bronze to Silver)

Notebook: `Transformations/Trasnsformation_01_csv_to_DeltaTable`

| Cell | Purpose |
| --- | --- |
| 1 - Data Type Casting | Preview (`LIMIT 10`) of the typed SELECT used for the load |
| 2 | `INSERT INTO silver.daily_pricing_silver` with casting, filtered incrementally |
| 3 | Markdown note: snippet to read `max(LAKEHOUSE_UPDATED_DATE)` |
| 4 | Inserts the watermark row (`process_name = 'daily_price_silver'`, `process_start_time = max(LAKEHOUSE_UPDATED_DATE)`, `success`) into `deltalakehouserun` |

**Incremental logic**
WHERE bronze.daily_pricing.arriving_time >
COALESCE(MAX(process_start_time) of successful 'daily_price_silver' runs, '1900-01-01')
* First run loads everything (watermark defaults to 1900-01-01).
* Last observed run inserted 90,139 rows into Silver.

**Transformations applied:** date parsing (`dd/MM/yyyy`), INT cast for `ROW_ID`, DECIMAL casts for quantity and prices (`try_cast` returns NULL for bad values instead of failing), and audit timestamps.

## 8. Gold Layer (Reporting Star Schema)

REPORTING_DIM_DATE_GOLD (DATE_ID)
|
REPORTING_DIM_STATE_GOLD --- REPORTING_FACT_DAILY_PRICING_GOLD --- REPORTING_DIM_MARKET_GOLD
(STATE_ID) | | (MARKET_ID)
REPORTING_DIM_PRODUCT_GOLD REPORTING_DIM_VARIETY_GOLD
(PRODUCT_ID) (VARIETY_ID)

### 8.1 Mapping specification - `REPORTING_DIM_STATE_GOLD` (in progress)
Notebook: `Transformations/New Notebook 2026-12-26 03:20:00`

| Source table | Source column | Target column | Rule | Conditions |
| --- | --- | --- | --- | --- |
| `silver.daily_pricing_silver` | `state_name` | `STATE_NAME` | Distinct state names | Only new/changed records, identified with `lakehouse_updated_date` |
| Derived | - | `STATE_ID` | Running sequence ID per unique state | No duplicate state names; new IDs continue from existing `MAX(STATE_ID)` |
| Derived | - | `lakehouse_inserted_date` | `current_timestamp()` | |
| Derived | - | `lakehouse_updated_date` | `current_timestamp()` | |

**Implemented so far**
* Stage 1: `silver.reporting_dim_state_stage_1` = distinct `STATE_NAME` from Silver where `LAKEHOUSE_INSERTED_DATE` > last successful `reportingDimensionTableLoad` watermark.

**Pending:** generate `STATE_ID` (`MAX(STATE_ID) + row_number()`), anti-join against existing dimension, insert into Gold, write the audit row. The same pattern applies to the Market, Product, Variety and Date dimensions, followed by the fact load (lookup of all dimension IDs).

## 9. Incremental Load and Audit Framework

All layers share one control table: `process_run_logs.deltalakehouserun`.

| Process name | Written by | Watermark meaning | Read by |
| --- | --- | --- | --- |
| `daily_pricing_ingest` | Ingestion notebook | `date_in_file` = pricing date ingested | Ingestion (next expected file date) |
| `daily_price_silver` | Transformation notebook cell 4 | `process_start_time` = max Silver `LAKEHOUSE_UPDATED_DATE` | Bronze -> Silver filter on `arriving_time` |
| `reportingDimensionTableLoad` | Gold dimension notebook (planned) | Last successful dimension load time | Silver -> Gold filter on `LAKEHOUSE_INSERTED_DATE` |

**Pattern per step:** read watermark -> process only newer rows -> write data -> insert audit row with status `success`.

**Useful checks**
* Latest run per process: `SELECT process_name, max(process_start_time) FROM deltalakehouserun GROUP BY 1`.
* Ingested days: `SELECT DISTINCT date_in_file FROM deltalakehouserun WHERE process_name = 'daily_pricing_ingest'`.

## 10. Orchestration (Lakeflow Job)

**Job:** `Daily_Ingestion_HTTP_Price_Analytics` (job id `335089912905801`)

| Setting | Value |
| --- | --- |
| Trigger | Periodic, every 2 hours (unpaused) |
| Max concurrent runs | 1 (queueing enabled) |
| Performance target | Performance optimized (serverless) |
| Notifications | Email on success and failure to `20mecp01@iiitdmj.ac.in` |
| Run as | arya651999@gmail.com |

**Task DAG**
Daily_price_Source_Ingest (capturing-dailydata-HTTP, 2 retries, 3 min interval)
|-- Reference_MasterData -> masterdata.market_address -> /market_address
|-- Reference_contry_profile -> masterdata.country_profile -> /country_profile
|-- Reference_domestic_product_codes -> masterdata.domestic_product_codes -> /domestic_product_codes
|-- Reference_exchange_rates -> masterdata.exchange_rates -> /exchange_rates
|-- Reference_global_item_codes -> masterdata.global_item_codes -> /global_item_codes
All reference tasks run `Ingest-Price-ReferenceDB-datasource` in parallel after the daily ingest succeeds.

Note: the Bronze -> Silver and Silver -> Gold notebooks are **not yet** tasks in this job; they are currently run manually.

## 11. Monitoring and Alerts

* **Lakehouse Monitoring** is enabled on `process_run_logs.process_run_log`, producing `process_run_log_profile_metrics` and `process_run_log_drift_metrics`, visualised in the dashboard `process_run_log Monitoring` (folder `databricks_lakehouse_monitoring`). Note that the actively used audit table is `deltalakehouserun`; `process_run_log` currently has 0 rows.
* **Job email notifications** on success and failure.
* **SQL alert draft** in `Drafts/New Alert 2026-12-22 01:12:44` (not finalised).

## 12. How to Run the Project

**First-time setup**
1. Confirm the Unity Catalog external location for `stoageformarketanalytics` exists and you have READ/WRITE FILES.
2. Run the queries `prerequisite_single_run`, `bronze_layer_table`, `delta_table_silver`, `gold_layer` (in that order).

**Daily operation**
1. The job `Daily_Ingestion_HTTP_Price_Analytics` ingests the daily CSV and the 5 reference tables into Bronze (every 2 hours).
2. Run `Transformations/Trasnsformation_01_csv_to_DeltaTable` (cells 2 and 4) to load new Bronze rows into Silver and record the watermark.
3. Run the Gold dimension / fact notebooks (once completed).

**Ad-hoc ingest of a specific day**
Run `capturing-dailydata-HTTP` manually and set `source_file_url` to `https://retailpricing.blob.core.windows.net/labs/lab1/PW_MW_DR_<ddMMyyyy>.csv` and `source_sink_layer` to the Bronze path.

**Validation queries**
* Row counts: Bronze vs Silver vs Gold.
* Nulls after `try_cast` in Silver price columns indicate bad source values.
* Duplicates: `ROW_ID` + `DATE_OF_PRICING` should be unique in Silver.

## 13. Current Status, Known Issues and Recommendations

| Area | Status |
| --- | --- |
| Bronze ingestion (pricing + reference) | Done, scheduled |
| Bronze -> Silver | Done, manual run |
| Gold DDL | Done |
| Gold dimension loads | In progress (State stage 1 only) |
| Gold fact load | Not started |

**Known issues**
1. **Hard-coded credentials:** the JDBC URL in `Ingest-Price-ReferenceDB-datasource` contains a plain-text user and password. Move them to a Databricks secret scope (`dbutils.secrets.get`) or use a Unity Catalog connection (Lakehouse Federation), and rotate the password.
2. **Static source URL in job:** `source_file_url` is fixed to `PW_MW_DR_01012023.csv`, so every 2-hour run re-ingests the same day and appends duplicates to Bronze (978,652 Bronze rows vs 154,524 Silver rows). Build the URL dynamically from `next_expected_date_in_file` (e.g. a preceding task that sets a task value).
3. **Positional column mapping:** the Bronze CSV table relies on column 13 of the files mapping to `arriving_time`; a schema change in the file breaks the Silver filter. Consider Auto Loader into a Delta Bronze table with explicit schema.
4. **Destructive DDL:** `delta_table_silver` and `gold_layer` contain `DROP TABLE IF EXISTS`; do not rerun them after data is loaded.
5. **Silver `DATE_OF_PRICING` is string** although it holds a parsed date; change to `DATE` type.
6. **Status casing inconsistency:** ingestion writes `Success`, Silver writes `success`; filters are case-sensitive.
7. **Silver watermark** is written from `max(LAKEHOUSE_UPDATED_DATE)` (load time) but compared to Bronze `arriving_time` (ingest time); these come from different clocks. Prefer storing `max(arriving_time)` of the rows loaded.
8. **No deduplication** in Bronze -> Silver; consider `MERGE` on `DATE_OF_PRICING` + `ROW_ID`.
9. Notebook name typo: `Trasnsformation_01_csv_to_DeltaTable`; default-named Gold notebook should be renamed (e.g. `Transformation_02_Reporting_Dimension_Tables`).

## 14. Roadmap / Next Steps

1. Finish `REPORTING_DIM_STATE_GOLD` load (ID generation, insert, audit row), then replicate for Market, Product, Variety and Date dimensions.
2. Build the fact load `REPORTING_FACT_DAILY_PRICING_GOLD` joining Silver to all dimensions.
3. Add Silver and Gold notebooks as downstream tasks in the Lakeflow Job.
4. Model the Bronze reference JSON (market address, exchange rates, product codes) into Silver / Gold to enrich the fact table.
5. Fix the known issues in section 13 (secrets, dynamic file date, dedup).
6. Build an AI/BI dashboard on the Gold star schema (price trends by state, market and product).
7. Optionally migrate the flow to Lakeflow Spark Declarative Pipelines with expectations for data quality.
If you need any tweaks before saving this as README.md, let me know your preferred:
• Anchor links in the Table of Contents (so GitHub/repo viewers can jump straight to sections)
• Fence formatting for the ASCII diagrams (text instead of blank fences)
• Redactions for emails, job IDs, or paths before committing publicly
AI can make mistakes, so double-check responses 

