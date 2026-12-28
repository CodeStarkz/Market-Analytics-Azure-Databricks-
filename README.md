# Market Analytics Lakehouse on Azure Databricks

![Databricks](https://img.shields.io/badge/Databricks-Lakehouse-FF3621?logo=databricks&logoColor=white)
![Azure](https://img.shields.io/badge/Azure-ADLS%20Gen2%20%7C%20SQL%20DB-0078D4?logo=microsoftazure&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-Medallion-00ADD8)
![Unity Catalog](https://img.shields.io/badge/Unity%20Catalog-Governed-1B3139)

An end-to-end **Medallion Architecture** (Bronze, Silver, Gold) data platform built on **Azure Databricks** that ingests daily agricultural market (mandi) pricing data for India, cleans and types it into Delta tables, and models it into a **Gold star schema** ready for BI and analytics. Every load is **incremental** and **audited** through a watermark/process-run log table, and the whole flow is orchestrated with a **Lakeflow Job**.

---

## Table of Contents

1. [Highlights](#highlights)
2. [Architecture](#architecture)
3. [Tech Stack](#tech-stack)
4. [Repository Structure](#repository-structure)
5. [Data Sources](#data-sources)
6. [Data Model](#data-model)
7. [Pipeline Walkthrough](#pipeline-walkthrough)
8. [Incremental Load and Audit Framework](#incremental-load-and-audit-framework)
9. [Orchestration](#orchestration)
10. [Getting Started](#getting-started)
11. [Data Quality Checks](#data-quality-checks)
12. [Current Status](#current-status)
13. [Known Limitations and Improvements](#known-limitations-and-improvements)
14. [Roadmap](#roadmap)
15. [Author](#author)
16. [License](#license)

---

## Highlights

* **Multi-source ingestion**: daily CSV files over HTTP (Azure Blob) plus 5 reference tables from Azure SQL Database via JDBC.
* **Medallion layers** on ADLS Gen2 and Unity Catalog: raw Bronze, typed Silver, dimensional Gold.
* **Star schema** with 5 conformed dimensions (Date, State, Market, Product, Variety) and a daily pricing fact table.
* **Surrogate key generation** that continues from the existing `MAX(ID)` so re-runs never create duplicate dimension members.
* **Watermark-based incremental processing** at every layer, driven by a single audit table.
* **Lakeflow Job DAG** chaining ingestion, Silver transformation and dimension loads.
* **Lakehouse Monitoring** on the process-run log table.

| Layer | Table(s) | Rows (Dec 2026) |
| --- | --- | --- |
| Bronze | `bronze.daily_pricing` | ~1.35 M |
| Silver | `silver.daily_pricing_silver` | ~528 K |
| Gold | 5 dimensions + `reporting_fact_daily_pricing_gold` | ~528 K fact rows |

---

## Architecture

```mermaid
flowchart LR
    subgraph Sources
        A[Azure Blob<br/>Daily pricing CSV over HTTP<br/>PW_MW_DR_ddMMyyyy.csv]
        B[Azure SQL Database<br/>schema masterdata<br/>5 reference tables]
    end

    subgraph Bronze["Bronze - ADLS Gen2 (raw)"]
        C[daily-pricing/csv<br/>bronze.daily_pricing<br/>external CSV table]
        D[Reference JSON folders<br/>market_address, country_profile,<br/>domestic_product_codes,<br/>exchange_rates, global_item_codes]
    end

    subgraph Silver["Silver - Delta (typed)"]
        E[silver.daily_pricing_silver]
        S[Dimension staging tables<br/>reporting_dim_*_stage_1/2/3]
    end

    subgraph Gold["Gold - Delta (star schema)"]
        F[reporting_dim_date_gold]
        G[reporting_dim_state_gold]
        H[reporting_dim_market_gold]
        I[reporting_dim_product_gold]
        J[reporting_dim_variety_gold]
        K[reporting_fact_daily_pricing_gold]
    end

    L[(process_run_logs.deltalakehouserun<br/>audit + watermark)]

    A -- pandas read_csv --> C
    B -- Spark JDBC --> D
    C -- type casting + incremental filter --> E
    E --> S --> G & H & I & J
    F & G & H & I & J --> K
    E -- dimension lookups --> K
    C -.-> L
    E -.-> L
    K -.-> L
```

**Design principles**

* **Bronze** keeps data exactly as received (all strings, schema-on-read) so nothing is lost.
* **Silver** applies data types, date parsing and lakehouse audit columns (`LAKEHOUSE_INSERTED_DATE`, `LAKEHOUSE_UPDATED_DATE`).
* **Gold** holds conformed dimensions with running surrogate IDs and a fact table keyed by those IDs.
* **Incremental by default**: every step reads only rows newer than its last successful run recorded in the audit table.

---

## Tech Stack

| Area | Technology |
| --- | --- |
| Compute | Azure Databricks Serverless (notebooks and jobs) |
| Storage | Azure Data Lake Storage Gen2 |
| Table format | Delta Lake (Silver, Gold), external CSV (Bronze) |
| Governance | Unity Catalog (`market-analytics-catalog`) |
| Languages | PySpark, Spark SQL, pandas |
| Sources | Azure Blob Storage (HTTP), Azure SQL Database (JDBC) |
| Orchestration | Lakeflow Jobs |
| Monitoring | Databricks Lakehouse Monitoring, job email notifications |
| Version control | Databricks Git folders + GitHub |

---

## Repository Structure

```
Market-Analytics-Azure-Databricks-/
|-- README.md
|-- LICENSE
|-- Ingest-Price-ReferenceDB-datasource      # Azure SQL reference tables -> Bronze (JSON)
|-- setup/                                   # one-time DDL (saved SQL queries)
|   |-- prerequisite_single_run.sql          # process_run_logs schema + audit table
|   |-- bronze_layer_table.sql               # bronze schema + external CSV table
|   |-- delta_table_silver.sql               # silver schema + Delta table
|   `-- gold_layer.sql                       # gold schema + 5 dims + fact
|-- Ingestion/
|   `-- capturing-dailydata-HTTP             # daily CSV (HTTP) -> Bronze
`-- Transformations/
    |-- Trasnsformation_01_csv_to_DeltaTable # Bronze -> Silver
    |-- Notebook_dim_date                    # Gold date dimension
    |-- Notebook_dimstate                    # Gold state dimension
    |-- Notebook_dimMarket                   # Gold market dimension
    |-- Notebook_dimproduct                  # Gold product dimension
    |-- Notebook_dimvariety                  # Gold variety dimension
    `-- Notebook_reporting_fact_table        # Gold fact table
```

---

## Data Sources

### 1. Daily market pricing (CSV over HTTP)

* **URL pattern:** `https://retailpricing.blob.core.windows.net/labs/lab1/PW_MW_DR_<ddMMyyyy>.csv` (one file per pricing day).
* **Grain:** one row per pricing date x state x market x product x variety.

| Column | Description |
| --- | --- |
| `DATE_OF_PRICING` | Pricing date (`dd/MM/yyyy`) |
| `ROW_ID` | Source row identifier |
| `STATE_NAME` | Indian state |
| `MARKET_NAME` | Market (mandi) name |
| `PRODUCTGROUP_NAME` | Product group (e.g. Fruits, Vegetables) |
| `PRODUCT_NAME` | Commodity |
| `VARIETY` | Commodity variety |
| `ORIGIN` | Origin code |
| `ARRIVAL_IN_TONNES` | Arrival quantity in tonnes |
| `MINIMUM_PRICE` / `MAXIMUM_PRICE` / `MODAL_PRICE` | Price range and most frequent price |

### 2. Reference master data (Azure SQL Database)

Read with Spark JDBC from schema `masterdata` and landed in Bronze as JSON (full overwrite, one folder per table):
`market_address`, `country_profile`, `domestic_product_codes`, `exchange_rates`, `global_item_codes`.

---

## Data Model

All objects live in the Unity Catalog catalog `market-analytics-catalog` (quote the hyphenated name with backticks in SQL).

### Gold star schema

```mermaid
erDiagram
    REPORTING_FACT_DAILY_PRICING_GOLD }o--|| REPORTING_DIM_DATE_GOLD : DATE_ID
    REPORTING_FACT_DAILY_PRICING_GOLD }o--|| REPORTING_DIM_STATE_GOLD : STATE_ID
    REPORTING_FACT_DAILY_PRICING_GOLD }o--|| REPORTING_DIM_MARKET_GOLD : MARKET_ID
    REPORTING_FACT_DAILY_PRICING_GOLD }o--|| REPORTING_DIM_PRODUCT_GOLD : PRODUCT_ID
    REPORTING_FACT_DAILY_PRICING_GOLD }o--|| REPORTING_DIM_VARIETY_GOLD : VARIETY_ID

    REPORTING_FACT_DAILY_PRICING_GOLD {
        bigint DATE_ID FK
        bigint STATE_ID FK
        bigint MARKET_ID FK
        bigint PRODUCT_ID FK
        bigint VARIETY_ID FK
        bigint ROW_ID
        decimal ARRIVAL_IN_TONNES
        decimal MINIMUM_PRICE
        decimal MAXIMUM_PRICE
        decimal MODAL_PRICE
        timestamp lakehouse_inserted_date
        timestamp lakehouse_updated_date
    }
    REPORTING_DIM_DATE_GOLD {
        date CALENDAR_DATE
        bigint DATE_ID PK
    }
    REPORTING_DIM_STATE_GOLD {
        string STATE_NAME
        bigint STATE_ID PK
    }
    REPORTING_DIM_MARKET_GOLD {
        string MARKET_NAME
        bigint MARKET_ID PK
    }
    REPORTING_DIM_PRODUCT_GOLD {
        string PRODUCTGROUP_NAME
        string PRODUCT_NAME
        bigint PRODUCT_ID PK
    }
    REPORTING_DIM_VARIETY_GOLD {
        string VARIETY
        bigint VARIETY_ID PK
    }
```

### Table inventory

| Schema | Table | Format | Description |
| --- | --- | --- | --- |
| `bronze` | `daily_pricing` | External CSV | Raw daily pricing (strings) plus `arriving_time` / `ingested_time` |
| `silver` | `daily_pricing_silver` | Delta | Typed and cleaned pricing data with audit columns |
| `silver` | `reporting_dim_<entity>_stage_1/2/3` | Delta | Staging tables for each dimension load |
| `gold` | `reporting_dim_date_gold` | Delta | Calendar dimension (2023), `DATE_ID` = `yyyyMMdd` |
| `gold` | `reporting_dim_state_gold` | Delta | 25 states |
| `gold` | `reporting_dim_market_gold` | Delta | ~1.7 K markets |
| `gold` | `reporting_dim_product_gold` | Delta | ~215 product group / product combinations |
| `gold` | `reporting_dim_variety_gold` | Delta | ~430 varieties |
| `gold` | `reporting_fact_daily_pricing_gold` | Delta | Daily price and arrival measures keyed by dimension IDs |
| `process_run_logs` | `deltalakehouserun` | Delta | Audit and watermark table for every process |
| `process_run_logs` | `process_run_log` (+ metric tables) | Delta | Table monitored by Lakehouse Monitoring |

### Silver transformation rules (`silver.daily_pricing_silver`)

| Column | Type | Rule |
| --- | --- | --- |
| `DATE_OF_PRICING` | date value | `to_date(DATE_OF_PRICING, 'dd/MM/yyyy')` |
| `ROW_ID` | int | `CAST` |
| `STATE_NAME`, `MARKET_NAME`, `PRODUCTGROUP_NAME`, `PRODUCT_NAME`, `VARIETY`, `ORIGIN` | string | as-is |
| `ARRIVAL_IN_TONNES` | decimal(10,2) | `try_cast` (bad values become NULL) |
| `MINIMUM_PRICE`, `MAXIMUM_PRICE`, `MODAL_PRICE` | decimal(36,2) | `try_cast` / `cast` |
| `LAKEHOUSE_INSERTED_DATE`, `LAKEHOUSE_UPDATED_DATE` | timestamp | `current_timestamp()` |

### Fact table mapping (`gold.reporting_fact_daily_pricing_gold`)

| Target column | Source / rule |
| --- | --- |
| `DATE_ID` | Lookup `DATE_OF_PRICING` against `reporting_dim_date_gold.CALENDAR_DATE` |
| `STATE_ID` | Lookup `STATE_NAME` against `reporting_dim_state_gold` |
| `MARKET_ID` | Lookup `MARKET_NAME` against `reporting_dim_market_gold` |
| `PRODUCT_ID` | Lookup `PRODUCTGROUP_NAME` + `PRODUCT_NAME` against `reporting_dim_product_gold` |
| `VARIETY_ID` | Lookup `VARIETY` against `reporting_dim_variety_gold` |
| `ROW_ID`, `ARRIVAL_IN_TONNES`, `MINIMUM_PRICE`, `MAXIMUM_PRICE`, `MODAL_PRICE` | Direct mapping |
| `lakehouse_inserted_date`, `lakehouse_updated_date` | `current_timestamp()` |

---

## Pipeline Walkthrough

### 1. Ingestion: Source to Bronze

**`Ingestion/capturing-dailydata-HTTP`**

1. Read the daily CSV from HTTP with `pandas.read_csv`.
2. Derive `date_in_file` (most frequent `DATE_OF_PRICING`).
3. Convert to a Spark DataFrame, add `ingested_time`, and **append** to the Bronze ADLS folder.
4. Write an audit row (`daily_pricing_ingest`) and compute `next_expected_date_in_file` for the next run.

**`Ingest-Price-ReferenceDB-datasource`** (parameterised, reused for 5 tables)

| Widget | Example |
| --- | --- |
| `source_table_name` | `masterdata.market_address` |
| `pricing_reference_sink_layensme` | `bronze` |
| `reference_sink_storagename` | `<storage-account>` |
| `sink_folder_name` | `market_address` |

Reads the table through JDBC and writes JSON to `abfss://<container>@<storage-account>.dfs.core.windows.net/<folder>` in overwrite mode.

### 2. Transformation: Bronze to Silver

**`Transformations/Trasnsformation_01_csv_to_DeltaTable`**

* `INSERT INTO silver.daily_pricing_silver` with date parsing, numeric casting and audit timestamps.
* Only Bronze rows with `arriving_time` greater than the last successful `daily_price_silver` watermark are processed.
* Writes a new watermark row (`max(LAKEHOUSE_UPDATED_DATE)`) to the audit table.

### 3. Gold dimensions: Silver to Gold

Each dimension notebook (`Notebook_dimstate`, `Notebook_dimMarket`, `Notebook_dimproduct`, `Notebook_dimvariety`) follows the same **3-stage SCD Type 1 style pattern**:

| Stage | Table | Logic |
| --- | --- | --- |
| 1 | `silver.reporting_dim_<entity>_stage_1` | Distinct business keys from new/changed Silver rows |
| 2 | `silver.reporting_dim_<entity>_stage_2` | Anti-join against the Gold dimension to keep only new members; assign `ROW_NUMBER()` |
| 3 | `silver.reporting_dim_<entity>_stage_3` | Add `MAX(<entity>_ID)` already in Gold so new IDs continue the sequence |
| Load | `gold.reporting_dim_<entity>_gold` | `INSERT` the new members with audit timestamps |

`Notebook_dim_date` generates the calendar with `pandas.date_range`, derives `DATE_ID` as `yyyyMMdd`, and loads `reporting_dim_date_gold`.

### 4. Gold fact: Silver to Gold

**`Transformations/Notebook_reporting_fact_table`**

* Left-joins new Silver rows to all 5 dimensions to resolve surrogate IDs.
* Inserts into `gold.reporting_fact_daily_pricing_gold`.
* Records the watermark under process name `reportingFactTableLoad` with status `Completed`.

---

## Incremental Load and Audit Framework

A single control table, `process_run_logs.deltalakehouserun`, drives every incremental step.

| Column | Meaning |
| --- | --- |
| `process_name` | Logical process (see below) |
| `process_start_time` | Start time, or the high-water mark loaded by the process |
| `process_end_time` | End time |
| `date_in_file` | Pricing date contained in the ingested file |
| `process_duration` | Duration in seconds |
| `processed_date` | Run date |
| `process_status` | Run status |

| Process name | Written by | Watermark used for |
| --- | --- | --- |
| `daily_pricing_ingest` | Ingestion notebook | Next expected file date |
| `daily_price_silver` | Bronze to Silver notebook | Filtering Bronze on `arriving_time` |
| `reportingDimensionTableLoad` | Dimension notebooks | Filtering Silver for new dimension members |
| `reportingFactTableLoad` | Fact notebook | Filtering Silver on `lakehouse_updated_date` |

**Pattern per step:** read watermark, process only newer rows, write data, insert an audit row.

```sql
-- Latest watermark per process
SELECT process_name, process_status, max(process_start_time) AS last_watermark
FROM `market-analytics-catalog`.process_run_logs.deltalakehouserun
GROUP BY process_name, process_status;
```

---

## Orchestration

**Lakeflow Job:** `Daily_Ingestion_HTTP_Price_Analytics`

```mermaid
flowchart LR
    A[Daily_price_Source_Ingest] --> B1[Reference_MasterData]
    A --> B2[Reference_contry_profile]
    A --> B3[Reference_domestic_product_codes]
    A --> B4[Reference_exchange_rates]
    A --> B5[Reference_global_item_codes]
    B1 & B2 & B3 & B4 & B5 --> C[csv_to_delta_table_silver]
    C --> D1[capturing_cahnges_in_dim_state]
    C --> D2[capturing_cahnges_in_dim_market]
    C --> D3[capturing_cahnges_in_dim_product]
    C --> D4[capturing_cahnges_in_dim_variety]
```

* Daily ingest task retries twice with a 3-minute interval.
* The 5 reference loads run in parallel and reuse one parameterised notebook.
* The 4 dimension loads run in parallel after Silver completes.
* Email notifications on success and failure.
* The date dimension (one-time load) and the fact load are currently run manually; adding the fact notebook as a task after the dimension tasks is on the roadmap.

---

## Getting Started

### Prerequisites

* Azure Databricks workspace with Unity Catalog and serverless compute.
* ADLS Gen2 storage account with a `bronze` container, registered as a Unity Catalog **external location** (READ/WRITE FILES).
* Network access from Databricks to the Azure Blob HTTP source and to Azure SQL Database.
* Azure SQL credentials stored in a **Databricks secret scope** (never commit them).

### Setup

1. Clone this repository into a Databricks **Git folder**.
2. Create the catalog `market-analytics-catalog` (or change the catalog name in the scripts).
3. Run the setup DDL in order:
   1. `prerequisite_single_run` - audit schema and table
   2. `bronze_layer_table` - Bronze schema and external CSV table
   3. `delta_table_silver` - Silver schema and table
   4. `gold_layer` - Gold schema, dimensions and fact

   > **Warning:** `delta_table_silver` and `gold_layer` contain `DROP TABLE IF EXISTS`. Do not rerun them after data has been loaded.
4. Run `Transformations/Notebook_dim_date` once to populate the date dimension.
5. Create the Lakeflow Job (task graph above), set the notebook widgets, and run it.
6. Run `Transformations/Notebook_reporting_fact_table` to load the fact table.

### Example analytics query

```sql
USE CATALOG `market-analytics-catalog`;

SELECT s.STATE_NAME,
       p.PRODUCT_NAME,
       d.CALENDAR_DATE,
       avg(f.MODAL_PRICE)       AS avg_modal_price,
       sum(f.ARRIVAL_IN_TONNES) AS total_arrival_tonnes
FROM gold.reporting_fact_daily_pricing_gold f
JOIN gold.reporting_dim_state_gold   s ON f.STATE_ID   = s.STATE_ID
JOIN gold.reporting_dim_product_gold p ON f.PRODUCT_ID = p.PRODUCT_ID
JOIN gold.reporting_dim_date_gold    d ON f.DATE_ID    = d.DATE_ID
GROUP BY ALL
ORDER BY d.CALENDAR_DATE, s.STATE_NAME;
```

---

## Data Quality Checks

* **Row reconciliation:** Silver row count should equal fact row count after each fact load.
* **Orphan keys:** fact rows with a NULL dimension ID indicate a missing dimension member.
* **Cast failures:** NULLs in Silver price columns after `try_cast` point to bad source values.
* **Business rule:** `MINIMUM_PRICE <= MODAL_PRICE <= MAXIMUM_PRICE`.
* **Uniqueness:** `ROW_ID` + `DATE_OF_PRICING` should be unique in Silver.

---

## Current Status

| Component | Status |
| --- | --- |
| Bronze ingestion (pricing + reference data) | Done, orchestrated |
| Bronze to Silver | Done, orchestrated |
| Gold DDL | Done |
| Gold dimensions (Date, State, Market, Product, Variety) | Done (Date is a one-time load) |
| Gold fact load | Done, incremental, run manually |
| Fact load in job | Planned |
| BI dashboard | Planned |

---

## Known Limitations and Improvements

1. **Secrets:** move the JDBC user and password to a Databricks secret scope (`dbutils.secrets.get`) or a Unity Catalog connection.
2. **Static source file URL:** build the daily file URL dynamically from `next_expected_date_in_file` (for example via job task values) to avoid re-ingesting the same day and duplicating Bronze rows.
3. **Bronze schema:** the external CSV table relies on positional columns; Auto Loader into a Delta Bronze table with an explicit schema would be more robust.
4. **Deduplication:** use `MERGE` on `DATE_OF_PRICING` + `ROW_ID` in Silver and on the fact business key in Gold.
5. **Status values:** standardise `process_status` values (`Success`, `success`, `Completed`) across processes.
6. **Dimension watermark:** dimension notebooks read the `reportingDimensionTableLoad` watermark but do not write it yet; add the audit insert so each run only scans new Silver rows.
7. **Date dimension coverage:** the calendar covers 2023 only; extend it as new pricing dates arrive.
8. **Data types:** store Silver `DATE_OF_PRICING` as `DATE` instead of string.
9. **Naming:** fix the `Trasnsformation_01` typo and standardise task keys (`capturing_cahnges_*`).

---

## Roadmap

* Add the fact load as a downstream task in the Lakeflow Job.
* Model the Bronze reference JSON (market address, exchange rates, product codes) into Silver and Gold to enrich the fact table.
* Build an AI/BI dashboard on the Gold star schema (price trends by state, market and product).
* Add data quality expectations and alerts on the audit table.
* Migrate the flow to Lakeflow Spark Declarative Pipelines and package it as a Declarative Automation Bundle for CI/CD.

---

## Author

**Abhishek Singh** - Data Engineer

Feel free to open an issue or pull request with suggestions.

## License

This project is licensed under the terms of the [LICENSE](LICENSE) file in this repository.
