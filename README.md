## Repository Overview

This repository implements an **end-to-end e-commerce sales analytics pipeline** using Databricks, Python/PySpark, SQL concepts, and Lakeflow Spark Declarative Pipelines.

### Architecture

The project follows the **Medallion Architecture**:

- **Bronze** — Incrementally ingests raw e-commerce CSV orders through Databricks Auto Loader.
- **Silver** — Cleans, standardizes, converts data types, validates business rules, and separates valid and rejected records.
- **Gold** — Produces delivered-sales aggregations and business-facing analytics tables.

### Key Tables

| Layer | Tables |
|---|---|
| Bronze | `bronze_orders_sdp` |
| Silver | `silver_orders_cleaned`, `silver_orders_typed`, `silver_orders`, `silver_orders_rejected` |
| Gold | `gold_delivered_orders`, `gold_city_sales`, `gold_category_sales`, `gold_product_sales`, `gold_payment_analysis` |

### Implemented Analytics

- City-wise delivered revenue and rankings
- Category-wise order count, units sold, revenue, and ranking
- Product-wise revenue, units sold, and average selling price
- Payment-mode revenue, transaction value, and ranking

### Current Status

- Bronze ingestion and initial Silver cleaning/type conversions are documented.
- Silver valid and rejected tables have reportedly been created.
- The primary Gold analytics tables have implementation code.
- Gold order lifecycle and overall sales-summary tables remain planned.

### Technology and Platform

- Databricks Free Edition
- Unity Catalog
- Delta tables
- Lakeflow Spark Declarative Pipelines
- Apache Spark / PySpark
- CloudFiles Auto Loader
- Python at 100% of the repository language composition

**Purpose:** Convert raw retail order exports into validated, reusable analytics datasets that support revenue analysis, operational reporting, and dashboard development.

