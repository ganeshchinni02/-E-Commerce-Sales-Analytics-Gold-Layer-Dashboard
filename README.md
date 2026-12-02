E-Commerce Sales Data Engineering Pipeline
Implementation Document – Work Completed So Far
Item
Detail
Platform
Databricks Free Edition
Implementation approach
Lakeflow Spark Declarative Pipelines (SDP) with Python/PySpark
Architecture
Medallion Architecture (Bronze → Silver → Gold)
Current scope
Bronze layer implementation, Silver transformations and Gold aggregations (Gold partially implemented)


Contents
1. Project Overview
Purpose, approach and scope
2. Technology and Architecture
Technology stack, pipeline diagram, layers
3. Project Configuration
Catalog, schema, paths and file names
4. Bronze Layer
Auto Loader ingestion and acceptance checks
5. Silver Layer
Cleaning, typing and business validation rules
6. Gold Layer
Delivered-order analytics and aggregations
7. Project Status
Implementation status by layer
8. Implementation Notes
Constraints and cautions
9. Next Steps
Remaining Silver, pipeline and Gold work
Appendix A. Expected Source Columns
Expected source columns and types

1. Project Overview
This project builds an end-to-end e-commerce sales data pipeline using the Medallion Architecture. Daily order-export CSV files are ingested into Databricks, preserved in Bronze, cleaned and validated in Silver, and prepared for business-level aggregations in Gold.
The implementation is being developed using Lakeflow Spark Declarative Pipelines (SDP). Transformations are written in Python/PySpark. SQL may be used optionally for inspection, but is not the primary implementation approach.
1.1 Scope covered by this document
Bronze: Auto Loader ingestion with ingestion metadata columns.
Silver: string cleaning, standardization, blank-to-NULL normalization, type conversion and order amount calculation; final tables silver_orders and silver_orders_rejected.
Gold: delivered-orders preparation plus city, category, product and payment aggregations; order summary and sales summary still to be implemented.
2. Technology and Architecture
2.1 End-to-end pipeline diagram
Figure 1 shows how data flows from the source CSV files through the Bronze, Silver and Gold layers. Dashed boxes are planned and not yet implemented.

Figure 1 – End-to-end Medallion pipeline for the e-commerce sales data
2.2 Technology stack
Component
Used for
Databricks Free Edition
Development and execution platform
Lakeflow Spark Declarative Pipelines (SDP)
Declarative definition and management of pipeline tables
Apache Spark / PySpark
Transformation logic (Python)
Auto Loader (cloudFiles)
Incremental file ingestion from the landing folder
Delta tables
Storage, managed by the Lakeflow pipeline
Unity Catalog volume
Landing location for CSV files

2.3 Medallion layer summary
Layer
Purpose / expected output
Bronze
Raw source records with ingestion metadata. Table: bronze_orders_sdp
Silver
Cleaned, standardized, typed, validated records. Tables: silver_orders and silver_orders_rejected
Gold
Business aggregates and KPIs. Tables: gold_city_sales, gold_category_sales, gold_product_sales, gold_payment_analysis, gold_order_summary, gold_sales_summary

3. Project Configuration
The pipeline is configured with the following catalog, storage and file settings.
Setting
Configured value
Catalog
workspace
Schema
default
Volume path
/Volumes/ecommerce_sdp/ecommerce_data
Landing folder
Volumes/ecommerce_sdp/ecommerce_data/landing
Source CSV
ecommerce_orders.csv
Pipeline name
Ecommerence_ETL_SDP
Bronze source file
01_bronze_layer.py
Bronze validation notebook
02_bronze_validation
Silver transformation file
02_silver_layer.py

4. Bronze Layer – Implemented Design
Bronze ingests CSV files from the landing folder using Auto Loader and preserves the source values without applying business cleaning.
4.1 Source and target
Item
Value
Source
/Volumes/ecommerce_sdp/ecommerce_data/landing
Target table
ecommerence_sdp.ecommerce_sdp.bronze_orders_sdp

4.2 Bronze transformation code
Code 1  –  Bronze transformation (bronze_orders_sdp)   [Python (PySpark)]
from pyspark import pipelines as dp
from pyspark.sql.functions import current_timestamp, col

SOURCE_PATH = "/Volumes/ecommerce_sdp/ecommerce_data/landing"

@dp.table(
    name="bronze_orders_sdp",
    comment="Raw e-commerce order data ingested using Auto Loader"
)
def bronze_orders_sdp():

    raw_df = (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .option("cloudFiles.inferColumnTypes", "false")
        .load(SOURCE_PATH)
    )

    bronze_df = (
        raw_df
        .withColumn("ingestion_timestamp", current_timestamp())
        .withColumn("source_file_name", col("_metadata.file_path"))
    )

    return bronze_df


4.3 Key design points
Auto Loader reads new CSV files from the landing directory.
CSV header is enabled and source fields are retained as strings.
ingestion_timestamp records when a record is ingested.
source_file_name captures the source file path from file metadata.
The pipeline function returns a streaming DataFrame; Lakeflow manages table writing and pipeline state.
4.4 Bronze acceptance checks
Bronze row count should reconcile with the number of source CSV records ingested.
All original source columns should remain present and unchanged.
ingestion_timestamp and source_file_name should be populated.
The resulting table should be queryable as workspace.default.bronze_orders_sdp.
A second-file test can be used to verify incremental discovery on a subsequent pipeline update.
5. Silver Layer – Implemented Design So Far
Silver reads the Bronze streaming table and performs initial data preparation. The work completed so far covers string cleaning, standardization, blank-to-NULL normalization, type conversion, and order amount calculation.
5.1 Silver processing sequence
Read the Bronze streaming table.
Trim leading and trailing spaces and normalize repeated whitespace.
Standardize descriptive text fields.
Convert blank strings to NULL for fields subject to validation.
Convert order_date to DATE, quantity to INT, and unit_price to DECIMAL(12,2).
Derive order_amount as quantity multiplied by unit_price.
Create intermediate tables to inspect each transformation stage.


Figure 2 – Silver processing flow from Bronze to valid and rejected outputs
5.2 Cleaning and standardization
The first Silver intermediate table is silver_orders_cleaned.
Code 2  –  Cleaning and standardization (silver_orders_cleaned)   [Python (PySpark)]
from pyspark import pipelines as dp
from pyspark.sql.functions import col, trim, regexp_replace, initcap, upper

def read_bronze():
    return spark.readStream.table(
        "ecommerence_sdp.default.bronze_orders_sdp"
    )

def clean_string_columns(df):
    string_columns = [
        "order_id", "customer_id", "customer_name", "city",
        "product_name", "category", "payment_mode", "order_status"
    ]

    for column_name in string_columns:
        df = df.withColumn(
            column_name,
            regexp_replace(trim(col(column_name)), r"\\s+", " ")
        )
    return df

def standardize_columns(df):
    return (
        df
        .withColumn("customer_name", initcap(col("customer_name")))
        .withColumn("city", initcap(col("city")))
        .withColumn("product_name", initcap(col("product_name")))
        .withColumn("category", initcap(col("category")))
        .withColumn("payment_mode", upper(col("payment_mode")))
        .withColumn("order_status", initcap(col("order_status")))
    )

@dp.table(
    name="silver_orders_cleaned",
    comment="Cleaned and standardized e-commerce order records"
)
def silver_orders_cleaned():
    df = read_bronze()
    df = clean_string_columns(df)
    df = standardize_columns(df)
    return df


5.3 Missing-value normalization and type conversion
The next intermediate table is silver_orders_typed. The transformation normalizes empty strings to NULL and attempts safe type conversion so malformed values can be identified during validation.
Code 3  –  Blank-to-NULL handling and type conversion (silver_orders_typed)   [Python (PySpark)]
from pyspark.sql.functions import col, when, trim, coalesce, expr

def handle_missing_values(df):
    columns_to_check = [
        "order_id", "order_date", "customer_id", "customer_name",
        "city", "product_name", "category", "quantity",
        "unit_price", "payment_mode", "order_status"
    ]

    for column_name in columns_to_check:
        df = df.withColumn(
            column_name,
            when(trim(col(column_name)) == "", None)
            .otherwise(col(column_name))
        )
    return df

def convert_data_types(df):
    df = df.withColumn(
        "order_date",
        coalesce(
            expr("try_to_timestamp(order_date, 'dd/MM/yyyy')"),
            expr("try_to_timestamp(order_date, 'yyyy-MM-dd')")
        ).cast("date")
    )

    df = df.withColumn(
        "quantity",
        expr("try_cast(quantity AS INT)")
    )

    df = df.withColumn(
        "unit_price",
        expr("try_cast(unit_price AS DECIMAL(12,2))")
    )

    df = df.withColumn(
        "order_amount",
        (
            col("quantity").cast("decimal(12,2)") *
            col("unit_price")
        ).cast("decimal(18,2)")
    )
    return df

@dp.table(
    name="silver_orders_typed",
    comment="Records with blank values normalized and data types converted"
)
def silver_orders_typed():
    df = spark.readStream.table(
        "workspace.default.silver_orders_cleaned"
    )
    df = handle_missing_values(df)
    df = convert_data_types(df)
    return df


5.4 Expected type conversions
Column
Input type
Silver type
order_date
String
Date
quantity
String
Integer
unit_price
String
Decimal(12,2)
order_amount
Not present
Decimal(18,2), derived

5.5 Business validation rules
The following rules apply to the remaining Silver work. Invalid records are retained in silver_orders_rejected with one or more rejection reasons. Valid records are written to silver_orders.
Rule
Field
Validation requirement
R1
order_id
Must not be NULL or empty.
R2
order_date
Must be a valid date.
R3
quantity
Must be greater than zero.
R4
unit_price
Must be greater than zero.
R5
Required fields
customer_id, product_name, category, city and payment_mode must not be empty.
R6
order_status
Must be one of Delivered, Shipped, Pending, Cancelled or Returned.


Note: Customer name is allowed to be empty according to the current project specification.


6. Gold Layer – Business Analytics and Aggregations
The Gold layer converts validated Silver records into business-ready datasets. The implementation uses PySpark DataFrame aggregations and Lakeflow Spark Declarative Pipelines (SDP). The final Gold design contains six business-facing aggregation tables, plus a reusable delivered-orders preparation table.
6.1 Gold source and target tables
Object
Type / source
Purpose
gold_delivered_orders
Streaming table from silver_orders
Reusable input containing only Delivered records
gold_city_sales
Materialized view
City-wise delivered order count, revenue, average order value and revenue rank
gold_category_sales
Materialized view
Category-wise delivered order count, units sold, revenue, average order value and rank
gold_product_sales
Materialized view
Product-wise delivered order-record count, units sold, revenue, average selling price and rank
gold_payment_analysis
Materialized view
Payment-mode-wise delivered order count, revenue, average transaction value and rank
gold_order_summary
Planned materialized view
Order lifecycle and status distribution across all valid Silver records
gold_sales_summary
Planned materialized view
Overall business KPIs and delivered sales summary

6.2 Gold business rule
Rule: Revenue-based Gold analysis uses Delivered orders only. Cancelled, Returned, Pending and Shipped records are excluded from delivered revenue. They remain in the Silver source and are intended to be included in the order lifecycle summary. This distinction prevents non-delivered orders from inflating sales revenue while preserving operational visibility.


6.3 Step 1 – Prepare delivered orders
The first Gold transformation reads the final Silver table as a streaming source, filters records whose order_status is Delivered, and exposes the result as the reusable Gold table gold_delivered_orders.
Code 4  –  Delivered orders (gold_delivered_orders)   [Python (PySpark)]
from pyspark import pipelines as dp
from pyspark.sql.functions import col

def read_silver():
    return spark.readStream.table(
        "ecommerce_sdp.default.silver_orders_cleaned"

    )

def get_delivered_orders(df):
    return df.filter(col("order_status") == "Delivered")

@dp.table(
    name="gold_delivered_orders",
    comment="Delivered e-commerce orders prepared for Gold analytics"
)
def gold_delivered_orders():
    silver_df = read_silver()
    delivered_df = get_delivered_orders(silver_df)
    return delivered_df


6.4 Step 2 – City-wise sales
Target: gold_city_sales. The materialized view groups delivered records by city and calculates delivered order-record count, total revenue, average order value and revenue rank.
Code 5  –  City-wise sales (gold_city_sales)   [Python (PySpark)]
from pyspark import pipelines as dp
from pyspark.sql.functions import col, sum, count, avg, round, dense_rank
from pyspark.sql.window import Window

@dp.materialized_view(
    name="gold_city_sales",
    comment="City-wise delivered orders and sales performance"
)
def gold_city_sales():
    delivered_df = spark.read.table("gold_delivered_orders")

    city_sales_df = (
        delivered_df
        .groupBy("city")
        .agg(
            count("*").alias("total_delivered_orders"),
            round(avg("unit_price"), 2).alias("average_order_value"),
            sum("unit_price").alias("total_revenue")
        )
    )

    ranking_window = Window.orderBy(col("total_revenue").desc())

    return city_sales_df.select(
        "*",
        dense_rank().over(ranking_window).alias("revenue_rank")
    )


6.5 Step 3 – Category-wise sales
Target: gold_category_sales. The materialized view groups delivered records by category and calculates delivered order-record count, units sold, revenue, average order value and revenue rank.
Code 6  –  Category-wise sales (gold_category_sales)   [Python (PySpark)]
from pyspark import pipelines as dp
# from databricks import pipelines as dp
from pyspark.sql.functions import col, sum, count, avg, round, dense_rank
from pyspark.sql.window import Window


@dp.materialized_view(
    name="gold_category_sales",
    comment="Category-wise delivered sales and product performance"
)
def gold_category_sales():
    delivered_df = spark.read.table("gold_delivered_orders")


    category_sales_df = (
        delivered_df
        .groupBy("category")
        .agg(
            count("*").alias("total_delivered_orders"),
            sum("quantity").alias("total_units_sold"),
            sum("order_id").alias("total_revenue"),
            round(avg("order_id"), 2).alias("average_order_value")
        )
    )


    ranking_window = Window.orderBy(col("total_revenue").desc())


    return category_sales_df.select(
        "*",
        dense_rank().over(ranking_window).alias("revenue_rank")
    )




6.6 Step 4 – Product-wise sales
Target: gold_product_sales. The materialized view groups delivered records by product and calculates order-record count, units sold, revenue, average selling price per unit and revenue rank.
Code 7  –  Product-wise sales (gold_product_sales)   [Python (PySpark)]
from pyspark import pipelines as dp
from pyspark.sql.functions import col, sum, count, dense_rank, round
from pyspark.sql.window import Window

@dp.materialized_view(
    name="gold_product_sales",
    comment="Product-wise delivered sales and product performance"
)
def gold_product_sales():
    delivered_df = spark.read.table("gold_delivered_orders")

    product_sales_df = (
        delivered_df
        .groupBy("product_name")
        .agg(
            count("*").alias("total_order_records"),
            sum("quantity").alias("total_units_sold"),
            sum("order_amount").alias("total_revenue"),
            round(
                sum("order_amount") / sum("quantity"), 2
            ).alias("average_selling_price")
        )
    )

    ranking_window = Window.orderBy(col("total_revenue").desc())

    return product_sales_df.withColumn(
        "revenue_rank",
        dense_rank().over(ranking_window)
    )


6.7 Step 5 – Payment analysis
Target: gold_payment_analysis. The materialized view groups delivered records by payment mode and calculates delivered order-record count, total revenue, average transaction value and revenue rank.
Code 8  –  Payment analysis (gold_payment_analysis)   [Python (PySpark)]
from pyspark import pipelines as dp
from pyspark.sql.functions import col, sum, count, round, dense_rank
from pyspark.sql.window import Window

@dp.materialized_view(
    name="gold_payment_analysis",
    comment="Payment mode-wise delivered orders and revenue analysis"
)
def gold_payment_analysis():
    delivered_df = spark.read.table("gold_delivered_orders")

    payment_df = (
        delivered_df
        .groupBy("payment_mode")
        .agg(
            count("*").alias("total_delivered_orders"),
            sum("order_amount").alias("total_revenue"),
            round(
                sum("order_amount") / count("*"), 2
            ).alias("average_transaction_value")
        )
    )

    ranking_window = Window.orderBy(col("total_revenue").desc())

    return payment_df.withColumn(
        "revenue_rank",
        dense_rank().over(ranking_window)
    )


6.8 Validation examples
Inspect a Gold table from a validation notebook:
Code 9  –  Gold validation queries   [Python (PySpark)]
city_sales_df = spark.read.table(
    "workspace.default.gold_city_sales"
)
display(city_sales_df.orderBy("revenue_rank"))

category_sales_df = spark.read.table(
    "workspace.default.gold_category_sales"
)
display(category_sales_df.orderBy("revenue_rank"))

product_sales_df = spark.read.table(
    "workspace.default.gold_product_sales"
)
display(product_sales_df.orderBy("revenue_rank"))

payment_df = spark.read.table(
    "workspace.default.gold_payment_analysis"
)
display(payment_df.orderBy("revenue_rank"))


Important: Revenue reconciliation: the sum of total_revenue across city, category, product and payment aggregations should reconcile to the total order_amount in gold_delivered_orders, provided the grouping dimensions are populated for every delivered record. If records have missing grouping dimensions, investigate those records rather than assuming the totals will match.


Important: Metric interpretation: count('*') counts delivered order records, not necessarily distinct order IDs. If the source grain is order-line level, order counts should be calculated with countDistinct('order_id') where the business definition requires unique orders. Product units sold should continue to use sum(quantity).


7. Project Status
The table below consolidates the status of every work item across all three layers. Cells are colour-coded: green = created, amber = code or rules provided, red = pending, grey = not started.
7.1 Status by layer
Layer
Work item
Status / note
Bronze
Auto Loader ingestion code
Code provided; runtime validation should be confirmed.
Bronze
Metadata columns
Code provided; confirm non-null values.
Bronze
Row-count and schema validation
Validation steps provided; final results not yet recorded in this document.
Silver
String cleaning
Code provided.
Silver
Standardization
Code provided.
Silver
Blank-to-NULL handling
Code provided.
Silver
Data type conversion
Code provided; successful pipeline execution should be confirmed.
Silver
Business validation (R1–R6)
Rules defined; validation code not included in this document.
Silver
Duplicate handling
Pending; confirm order grain before deduplicating.
Silver
silver_orders and silver_orders_rejected
Created; confirmed by the user.
Gold
gold_delivered_orders
Code provided; successful pipeline execution not confirmed here.
Gold
gold_city_sales
Code provided; successful pipeline execution not confirmed here.
Gold
gold_category_sales
Code provided; successful pipeline execution not confirmed here.
Gold
gold_product_sales
Code provided; successful pipeline execution not confirmed here.
Gold
gold_payment_analysis
Code provided; successful pipeline execution not confirmed here.
Gold
gold_order_summary
Not implemented yet.
Gold
gold_sales_summary
Not implemented yet.


7.2 Summary
Bronze implementation and initial Silver transformations have been documented. The user has confirmed that the final Silver tables silver_orders and silver_orders_rejected are created. Gold implementation has progressed through the delivered-orders preparation, city-wise sales, category-wise sales, product-wise sales and payment analysis code steps. Gold order summary and overall sales summary remain to be implemented. Runtime success of each Gold table should be recorded after pipeline execution.
8. Important Implementation Notes
The existing batch table bronze_orders may already exist. The SDP implementation uses bronze_orders_sdp to avoid overwriting or colliding with it.
The pipeline target catalog and schema are workspace and default.
Do not place manual checkpoint or schema-tracking folders inside the landing directory for this Lakeflow pipeline.
Do not drop or overwrite existing tables without checking dependencies and confirming the intended target.

Important: Deduplication must be based on the true business grain. If an order can contain multiple product lines, order_id alone is not a safe unique key.


Note: The document records implementation steps and code supplied so far; it does not claim that every pipeline update or validation has been confirmed successful.


9. Next Steps
9.1 Pipeline and Silver steps
Run the pipeline and confirm silver_orders_typed is created.
Inspect the schema and sample rows in silver_orders_typed.
Apply the six business validation rules.
Generate rejection reasons and split valid versus rejected records.
Confirm the order grain and implement safe duplicate handling.
Reconcile Bronze count against valid, rejected and duplicate counts.
Build Gold aggregations: city, category, product, payment, order summary and overall sales summary.
9.2 Remaining Gold work
Step 6: Build gold_order_summary from all valid Silver records to report counts by order status and other order lifecycle metrics.
Step 7: Build gold_sales_summary for overall delivered sales KPIs.
Run the full pipeline and confirm all Gold datasets are successfully created and refreshed.
Validate totals and reconcile Gold revenue against the delivered-orders preparation table.
Review whether order counts should mean order records or distinct order IDs based on the source data grain.
Appendix A. Expected Source Columns
The Bronze layer keeps all of the following columns as strings. The Silver type column shows the type after conversion.
Column
Bronze type
Silver type
order_id
String
String
order_date
String
Date
customer_id
String
String
customer_name
String
String
city
String
String
product_name
String
String
category
String
String
quantity
String
Integer
unit_price
String
Decimal(12,2)
payment_mode
String
String
order_status
String
String


Plain list: order_id, order_date, customer_id, customer_name, city, product_name, category, quantity, unit_price, payment_mode, order_status
