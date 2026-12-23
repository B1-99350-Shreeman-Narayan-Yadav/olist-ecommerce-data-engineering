# Olist E-Commerce Data Engineering Project

An end-to-end Data Engineering project built using **Python, AWS S3, Databricks, PySpark, Apache Kafka, Apache Airflow and Power BI**.

The project demonstrates batch data ingestion, data quality validation, distributed data processing, real-time-style order event ingestion, data orchestration and business intelligence.

## 1. Project Overview

E-commerce platforms generate large amounts of data through customer orders, payments, products, sellers and reviews.

The objective of this project is to build a data engineering pipeline that ingests, processes, validates and transforms e-commerce data into analytics-ready datasets.

The project uses the Brazilian Olist E-Commerce dataset.

## 2. Technologies Used

| Technology           | Purpose                                |
| -------------------- | -------------------------------------- |
| Python               | Data ingestion and scripting           |
| Pandas               | Initial data exploration               |
| AWS S3               | Cloud data lake storage                |
| Databricks           | Data processing platform               |
| PySpark              | Distributed data processing            |
| Delta / Spark Tables | Structured data processing and storage |
| Apache Kafka         | Order event ingestion                  |
| Apache Airflow       | Workflow orchestration                 |
| Docker               | Running Airflow services               |
| Power BI             | Business intelligence and dashboards   |
| Git & GitHub         | Version control                        |

## 3. Architecture

```text
                 OLIST DATASET
                       |
                       v
              Python Batch Ingestion
                       |
                       v
                 AWS S3 (RAW)
                       |
                       v
                  DATABRICKS
                       |
              BRONZE LAYER
                       |
              SILVER LAYER
                       |
               GOLD LAYER
                       |
                       v
                  POWER BI
                  DASHBOARD


          KAFKA ORDER EVENT PIPELINE

             Order Producer
                    |
                    v
               Kafka Topic
                    |
                    v
              Order Consumer
                    |
                    v
              JSONL Output
                    |
                    v
            S3 / Databricks
```

**Airflow orchestration:**

```text
       Apache Airflow
              |
              v
       olist_batch_pipeline
              |
              v
         upload_to_s3
              |
              v
      data_quality_check
```

## 4. Data Engineering Workflow

### Step 1: Data Ingestion

- Used Python and Boto3 to upload Olist CSV datasets to AWS S3.
- Organized datasets into separate folders.
- Implemented checks to avoid unnecessary repeated uploads.

### Step 2: Data Exploration

- Explored datasets using Python and Pandas.
- Examined dataset dimensions, columns, data types and duplicates.
- Identified data quality issues.

### Step 3: Databricks Processing

Implemented the Medallion Architecture using Databricks and PySpark.

**Bronze Layer**

- Ingested raw datasets.
- Stored initial structured data.

**Silver Layer**

- Cleaned and transformed datasets.
- Handled data quality issues.
- Prepared datasets for analytical processing.

**Gold Layer**

- Created business-oriented analytical datasets.
- Prepared aggregated data for reporting.

### Step 4: Kafka Order Ingestion

- Created a Kafka topic named `olist_orders`.
- Developed a Python order producer.
- Developed a Kafka consumer.
- Generated and consumed sample order events.
- Tested the order event ingestion workflow.

### Step 5: Apache Airflow Orchestration

- Configured Apache Airflow using Docker Compose.
- Created a DAG named `olist_batch_pipeline`.
- Implemented two tasks:
  1. `upload_to_s3`
  2. `data_quality_check`
- Configured task dependencies.
- Successfully executed the DAG and verified both tasks.

### Step 6: Power BI Dashboard

Connected processed analytical data to Power BI.

Created visualizations for:

- Total Revenue
- Total Orders
- Total Customers
- Average Order Value
- Total Items Sold
- Top 10 analytical categories
- Payment Type Distribution

## 5. Dataset Information

The Olist dataset contains nine CSV files:

- Customers
- Orders
- Order Items
- Payments
- Reviews
- Products
- Sellers
- Geolocation
- Product Category Translation

## 6. Project Highlights

- End-to-end data ingestion using Python and AWS S3.
- Cloud-based data lake implementation.
- Medallion Architecture using Databricks.
- Data transformations using PySpark.
- Kafka-based order event ingestion.
- Workflow orchestration using Apache Airflow.
- Docker-based Airflow environment.
- Data quality validation.
- Business intelligence dashboard using Power BI.

## 7. Project Structure

```text
ecommerce-data-engineering/
│
├── airflow/
│   ├── dags/
│   │   └── olist_batch_pipeline.py
│   └── docker-compose.yaml
│
├── data/
│   └── raw/
│
├── src/
│   ├── ingestion/
│   │   └── s3_batch_upload.py
│   ├── streaming/
│   │   ├── order_producer.py
│   │   └── order_consumer.py
│   └── data_quality_check.py
│
├── README.md
└── .gitignore
```

_Note: The structure above highlights the main project components._

## 8. Key Learning Outcomes

- Understanding end-to-end data engineering workflows.
- Working with cloud object storage.
- Implementing data lake architecture.
- Processing datasets using PySpark.
- Understanding Bronze, Silver and Gold layers.
- Working with Kafka producers and consumers.
- Orchestrating workflows using Airflow.
- Containerizing services using Docker.
- Building analytical dashboards using Power BI.

## 9. Future Enhancements

- Automate additional Databricks processing through Airflow.
- Improve monitoring and failure handling.
- Add automated pipeline testing.
- Extend Kafka ingestion for continuous event processing.

## 10. Author

**Data Engineering Portfolio Project**

Technologies: Python | AWS | Databricks | PySpark | Kafka | Airflow | Docker | Power BI


---

**Note:** AWS credentials, passwords, access keys and other sensitive configuration files should never be committed to GitHub.
