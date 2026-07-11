# 🛒 Enterprise Retail Analytics Platform on Databricks Lakehouse

## Overview

The **Enterprise Retail Analytics Platform** is an end-to-end Data Engineering project built on the **Databricks Lakehouse Platform** using **Lakeflow Spark Declarative Pipelines (SDP)**. The project demonstrates how enterprise retail data from multiple operational systems can be ingested, transformed, governed, and delivered as business-ready analytics.

The solution follows the **Medallion Architecture (Bronze → Silver → Gold)** to create scalable, reliable, and maintainable data pipelines while implementing modern data engineering best practices such as incremental processing, Change Data Capture (CDC), Slowly Changing Dimensions (SCD Type 2), data quality enforcement, and centralized governance with Unity Catalog.

---

## Architecture

The platform integrates data from multiple enterprise systems:

* **PostgreSQL** – Product catalog and inventory management
* **Salesforce CRM** – Customer accounts and sales opportunities
* **Azure Blob Storage** – Retail transaction CSV files

Data is ingested using **Lakeflow Connect** and **Auto Loader**, transformed through **Lakeflow Spark Declarative Pipelines (SDP)** into Bronze, Silver, and Gold layers, and finally exposed through **Metric Views** and interactive dashboards for business reporting.

---

## Key Features

* Multi-source enterprise data integration
* Lakeflow Spark Declarative Pipelines (SDP)
* Bronze → Silver → Gold Medallion Architecture
* Incremental processing
* Auto Loader with schema inference and evolution
* Change Data Capture (CDC)
* Slowly Changing Dimensions (SCD Type 2)
* Unity Catalog governance and lineage
* Data Quality Expectations and validation
* Fact & Dimension modeling
* Metric Views (Semantic Layer)
* Databricks Jobs orchestration
* Interactive business dashboards
* AI-assisted development using Databricks Genie Code

---

## Project Workflow

```text
PostgreSQL ─┐
            ├──► Bronze Layer
Salesforce ─┤
            │
Blob Storage┘
                │
                ▼
           Silver Layer
                │
                ▼
            Gold Layer
                │
                ▼
           Metric Views
                │
                ▼
       Business Dashboards
```

---

## Technologies Used

* Databricks Lakehouse
* Lakeflow Spark Declarative Pipelines (SDP)
* Apache Spark
* Delta Lake
* Unity Catalog
* Auto Loader
* Lakeflow Connect
* PostgreSQL
* Salesforce CRM
* Azure Blob Storage
* Python
* SQL
* Databricks Jobs
* Databricks Dashboards
* Databricks Genie Code AI

---

## Skills Demonstrated

* Data Engineering
* ETL Pipeline Development
* Lakehouse Architecture
* Data Modeling
* Medallion Architecture
* CDC & SCD Type 2
* Data Quality Engineering
* Workflow Orchestration
* Cloud Data Platforms
* Business Analytics

---

## Business Value

This platform provides a unified analytics solution by combining retail transactions, CRM, inventory, and product data into a governed Lakehouse. The processed data enables sales analysis, customer insights, inventory monitoring, and executive reporting through curated datasets and business-ready dashboards.

---

## Repository Structure

```text
Retail_Analytics/
│
├── ingestion/
├── bronze/
├── silver/
├── gold/
├── semantic_layer/
├── dashboards/
├── jobs/
├── architecture/
└── README.md
```

---

## Author

**Chaduer Isaac**

Aspiring Data Engineer passionate about building scalable data platforms, modern ETL pipelines, and analytics solutions using Databricks, Apache Spark, SQL, and cloud technologies.
