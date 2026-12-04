# Subscriber Usage & Churn Analytics
### End-to-End Data Engineering Project

An end-to-end Telecom Data Engineering project built using **Databricks, PySpark, Delta Lake, Lakeflow Spark Declarative Pipelines, and Databricks Workflows** to analyze subscriber usage, revenue, customer support, and churn.

## Project Overview

A telecom operator wants to understand why subscribers leave, how customers use their services, and whether network quality or customer support experiences contribute to churn.

This project develops an automated data pipeline that ingests raw CSV files, cleans and validates records, creates business-ready analytics tables, and presents insights through a Databricks AI/BI Dashboard.

## Business Objectives

- Analyze subscriber churn by region, plan, and churn reason.
- Understand monthly usage, revenue, and dropped calls.
- Evaluate customer support tickets and resolution times.
- Identify relationships between support experience, network quality, and subscriber churn.
- Build a reliable, repeatable data pipeline with data-quality validation.

## Technology Stack

| Technology | Purpose |
|---|---|
| Databricks | Data engineering platform |
| PySpark | Data processing and transformations |
| Delta Lake | Reliable table storage |
| Auto Loader | CSV ingestion |
| Lakeflow Spark Declarative Pipelines | Pipeline development |
| Medallion Architecture | Bronze, Silver, and Gold layers |
| Databricks Workflows | Pipeline orchestration |
| Databricks AI/BI Dashboard | Reporting and visualization |
| SQL | Analytics and validation |

## Source Data

The project uses four synthetic CSV datasets covering January to June 2026.

| File | Description | Source Rows |
|---|---|---:|
| plans.csv | Prepaid and postpaid plans | 8 |
| subscribers.csv | Subscriber master data | 910 |
| usage.csv | Monthly subscriber usage | 4,787 |
| tickets.csv | Customer support tickets | 1,293 |

The dataset contains deliberately introduced data-quality issues for validation practice. It does not contain real subscriber information.

## Solution Architecture

The project follows the Medallion Architecture.

### Bronze Layer – Raw Ingestion

- Ingests all four CSV files using Auto Loader.
- Preserves original source values.
- Adds ingestion timestamp and source filename.
- Stores raw records as Delta streaming tables.

### Silver Layer – Cleansing and Validation

- Trims and standardizes text fields.
- Converts dates and numeric columns into appropriate data types.
- Validates business rules and duplicate keys.
- Separates valid and rejected records.
- Stores validation reasons for rejected records.

### Gold Layer – Business Analytics

Creates four aggregated analytics tables:

| Gold Table | Purpose |
|---|---|
| gold_churn_summary | Subscriber churn by region and plan |
| gold_usage_summary | Usage, revenue, and dropped-call analytics |
| gold_ticket_summary | Support ticket and resolution analytics |
| gold_churn_drivers | Churn analysis by ticket and network bands |

## Pipeline Orchestration

**Lakeflow Spark Declarative Pipelines**
- Defines Bronze, Silver, and Gold transformations.
- Manages dataset dependencies.
- Builds and updates pipeline tables.

**Databricks Workflows**
- Executes the pipeline.
- Supports post-pipeline validation.
- Provides an orchestration and scheduling workflow.

## Dashboard – Usage and Churn Analytics

The Databricks AI/BI Dashboard is organized into three pages.

**Page 1: Churn Overview**
- Total subscribers
- Churned subscribers
- Churn rate
- Active subscribers
- Churn by region and plan
- Churn reasons
- Subscribers by plan type

**Page 2: Usage and Revenue**
- Subscriber-months
- ARPU
- Total data usage
- Dropped calls
- Monthly revenue trend
- Data usage by plan type
- Dropped calls by region
- ARPU by region

**Page 3: Support and Churn Drivers**
- Total tickets
- Average resolution hours
- Escalated tickets
- Churn rate for subscribers with three or more tickets
- Tickets by category
- Resolution time by region
- Churn by ticket band
- Churn by network band

## Data Quality and Reconciliation

The pipeline separates valid and rejected records to protect downstream analytics.

| Dataset | Bronze Records | Valid Records | Rejected Records |
|---|---:|---:|---:|
| Plans | 8 | 5 | 3 |
| Subscribers | 910 | 857 | 53 |
| Usage | 4,787 | 4,693 | 94 |
| Tickets | 1,293 | 1,239 | 54 |

Reconciliation rule:

`Bronze Records = Valid Records + Rejected Records`

## Key Business Insights

Expected results with the supplied synthetic dataset:

- **857** valid subscribers: 705 active and 152 churned.
- Overall churn rate: **17.74%**.
- Chennai has the highest regional churn rate at **27.11%**.
- Network quality and competitor offers are the leading recorded churn reasons, with 43 each.
- Churn rate is **36.75%** for subscribers with three or more support tickets.
- Poor network quality is associated with a **34.32%** churn rate.
- Total revenue: **₹2,695,923.73**.
- Total data usage: **271,904.86 GB**.
- Total dropped calls: **12,155**.

These are results documented for the supplied synthetic dataset, not live telecom business figures.

## Repository Structure

```text
subscriber-usage-churn-analytics/
│
├── README.md
├── architecture/
├── data/
├── notebooks/
├── pipeline/
├── sql/
├── dashboard/
└── screenshots/
```

## Learning Outcomes

Through this project, I worked on:

- Building an end-to-end data engineering pipeline.
- Implementing Medallion Architecture.
- Processing data using PySpark.
- Applying practical data-quality rules.
- Handling valid and rejected records.
- Creating Gold-layer analytics tables.
- Orchestrating pipeline execution.
- Developing business-focused dashboard requirements.

## Conclusion

This project demonstrates how raw telecom data can be transformed into reliable, analytics-ready datasets using Databricks. It connects data ingestion, transformation, validation, orchestration, and reporting into one end-to-end workflow.

**Project Domain:** Telecom Analytics  
**Project Type:** End-to-End Data Engineering  
**Platform:** Databricks

---
*Dataset: Synthetic learning dataset. No real subscriber information is used.*
