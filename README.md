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

