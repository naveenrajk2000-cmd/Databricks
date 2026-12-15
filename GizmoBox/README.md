# GizmoBox – End-to-End E-commerce Data Engineering Project

An end-to-end lakehouse data engineering project built with **Azure Databricks**, **Azure Data Lake Storage Gen2 (ADLS Gen2)**, **PySpark**, **Delta Lake**, and **Unity Catalog**. The project processes customer, address, and order data through a Bronze–Silver–Gold architecture and produces a customer-order summary for analytics.

> **Project note:** The course reference material originally labels this project “CircuitBox”. The project has been renamed **GizmoBox** for this portfolio. Resource names shown in course screenshots have intentionally been generalized; do not publish storage account keys, credentials, SAS tokens, or other secrets.

## Table of contents

- [Project overview](#project-overview)
- [Architecture](#architecture)
- [Technology stack](#technology-stack)
- [Source datasets](#source-datasets)
- [Data processing workflow](#data-processing-workflow)
- [Data quality and transformations](#data-quality-and-transformations)
- [Gold-layer output](#gold-layer-output)
- [Orchestration and reliability](#orchestration-and-reliability)
- [Repository structure](#repository-structure)
- [Screenshots](#screenshots)
- [Disclaimer](#disclaimer)

## Project overview

The objective of GizmoBox is to build a lakehouse pipeline for e-commerce operational data. Source files are stored in ADLS Gen2 and processed in Azure Databricks.

The pipeline follows the Medallion Architecture:

1. **Bronze:** Incrementally ingest source data and retain ingestion metadata.
2. **Silver:** Apply data quality expectations, clean and transform records, and maintain customer and address data.
3. **Gold:** Combine customer, address, and order information to create a customer-level order summary.

The final Gold output includes customer details, the customer's latest address, and aggregated order metrics.

## Architecture

### High-level flow

```text
ADLS Gen2
  └── Landing / operational_data
        ├── Customers
        ├── Addresses
        └── Orders
              |
              v
       Azure Databricks
              |
        Auto Loader
              |
              v
        Bronze Layer
     (incremental ingestion,
      ingestion metadata)
              |
              v
         Silver Layer
   (expectations, cleaning,
    transformations, history)
              |
              v
          Gold Layer
   (customer-order summary)
              |
              v
      Analytics / reporting
```

### Data governance and storage organization

The project uses **Unity Catalog** to organize and govern access to data in Databricks. The course architecture illustrates a catalog, schemas, an external location, a storage credential, and a volume mapped to the ADLS Gen2 storage layout.

Use environment-specific names in your own deployment. Do not place credential values or secrets in this repository.

## Technology stack

| Area | Technology |
|---|---|
| Cloud storage | Azure Data Lake Storage Gen2 (ADLS Gen2) |
| Data platform | Azure Databricks |
| Ingestion | Databricks Auto Loader |
| Processing | PySpark, SQL |
| Table format | Delta Lake |
| Governance | Unity Catalog |
| Pipeline framework | Lakeflow Declarative Pipelines (formerly Delta Live Tables) |
| Orchestration | Lakeflow Jobs |
| Architecture | Medallion (Bronze, Silver, Gold) |

## Source datasets

The project processes **three** source datasets:

| Dataset | Description |
|---|---|
| Customers | Customer profile information |
| Addresses | Customer address information |
| Orders | Customer order and item information |

The source data is provided as part of the course material and is stored in ADLS Gen2 before processing.

## Data processing workflow

### 1. Bronze layer – ingestion

Databricks Auto Loader is used to incrementally ingest the three source datasets into Bronze Delta tables:

- `Bronze_Customers`
- `Bronze_Addresses`
- `Bronze_Orders`

The ingestion design includes:

- Incremental file ingestion.
- Ingestion metadata columns:
  - `input_file_path`
  - `ingestion_timestamp`
- Retention of ingested source records for downstream processing and traceability.

The course design describes the Orders source as append-only, with each source record expected to be received once.

### 2. Silver layer – data quality and transformations

The Silver layer applies dataset-specific quality rules and transformations before data is used for analytics.

#### Customers

The customer-cleaning flow includes these expectations:

| Rule | Action |
|---|---|
| `customer_id` must not be null | Fail the record/pipeline expectation |
| `customer_name` must not be null | Drop invalid records |
| Telephone number should contain at least 10 characters | Warn |
| Email should be valid | Warn |
| Date of birth should not be before 1920 | Warn |

Transformations include casting `date_of_birth` and `created_date` to `DATE`.

The resulting `Silver_Customers` dimension uses **SCD Type 1** behavior, applying customer changes using `customer_id` as the key and `created_date` to determine change ordering, as described in the project design.

#### Addresses

The address-cleaning flow includes these expectations:

| Rule | Action |
|---|---|
| `customer_id` must not be null | Fail the record/pipeline expectation |
| `address_line_1` must not be null | Drop invalid records |
| Postcode should contain five digits | Warn |

Transformations include casting `created_date` to `DATE`.

The resulting `Silver_Addresses` dimension uses **SCD Type 2** behavior to preserve address history for a customer, with changes applied using `created_date`. The project design identifies `customer_id` as the key.

#### Orders

The order-cleaning flow includes these expectations:

| Rule | Action |
|---|---|
| `customer_id` must not be null | Fail the record/pipeline expectation |
| `order_id` must not be null | Fail the record/pipeline expectation |
| `order_status` must be one of `Pending`, `Shipped`, `Cancelled`, or `Completed` | Warn |
| `payment_method` must be one of `Credit Card`, `Bank Transfer`, or `PayPal` | Warn |

Transformations include:

- Casting `order_timestamp` to `TIMESTAMP`.
- Exploding the order items array so that each item in an order is represented as an individual record in the Silver orders output.

The resulting table is named `Silver_Orders`.

> The rules above reflect the supplied project diagrams. Confirm the exact expectation syntax and whether “fail” means a pipeline-failing expectation or a record-level action in the implemented code before describing the behavior more specifically.

## Gold-layer output

The Gold layer creates a customer-level summary by combining:

- `Silver_Customers` – customer attributes.
- `Silver_Addresses` – the latest address for each customer.
- `Silver_Orders` – order-level and item-level data.

The output is named `Gold_Customer_Order_Summary`.

It contains customer details such as:

- `customer_id`
- `customer_name`
- `date_of_birth`
- `telephone`
- `email`

It also includes the latest address fields:

- `address_line_1`
- `city`
- `state`
- `postcode`

And the following aggregated business metrics:

- `total_orders`
- `total_items_ordered`
- `total_order_amount`

This Gold-layer output is intended to support downstream analytics and reporting.

## Orchestration and reliability

The project uses Lakeflow Declarative Pipelines to define and execute the data processing flow, with Lakeflow Jobs used for workflow orchestration.

The project configuration also includes automated retries and notifications for pipeline execution/failure events.

## Repository structure

A suggested GitHub repository layout:

```text
GizmoBox/
├── README.md
├── architecture/
│   ├── source-data-model.png
│   ├── medallion-architecture.png
│   └── data-architecture.png
├── notebooks/
│   ├── bronze/
│   ├── silver/
│   └── gold/
├── pipelines/
├── screenshots/
│   ├── pipeline-dag.png
│   ├── workflow-run.png
│   └── gold-customer-order-summary.png
└── .gitignore
```

Adjust the folder names to match the files actually committed to the repository. Do not create empty folders just to match this example.

## Screenshots

Add screenshots from your own Databricks workspace to the repository and link them here. Suggested evidence:

1. Source data model.
2. ADLS Gen2 and Unity Catalog data organization (with sensitive identifiers hidden).
3. Medallion architecture.
4. Pipeline DAG.
5. Successful pipeline or Lakeflow Job run.
6. Gold customer-order summary output.

Example Markdown image syntax:

```markdown
![GizmoBox Medallion Architecture](architecture/medallion-architecture.png)
```

## Disclaimer

This is a personal learning project based on course-provided datasets and learning material. The project name used in this portfolio is **GizmoBox**. All implementation descriptions should be kept aligned with the notebooks, pipeline configuration, and job settings committed to this repository.

