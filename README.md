# 🚕 NYC Taxi Data Engineering: Hybrid ETL & ELT Pipelines with Kestra

![Kestra](https://img.shields.io/badge/Orchestration-Kestra-purple?style=for-the-badge&logo=kestra)
![Docker](https://img.shields.io/badge/Containerization-Docker-blue?style=for-the-badge&logo=docker)
![PostgreSQL](https://img.shields.io/badge/Database-PostgreSQL-336791?style=for-the-badge&logo=postgresql)
![GCP](https://img.shields.io/badge/Cloud-Google_Cloud-4285F4?style=for-the-badge&logo=googlecloud)
![BigQuery](https://img.shields.io/badge/Warehouse-BigQuery-4285F4?style=for-the-badge&logo=googlebigquery)

##  Summary

This project demonstrates two modern data pipeline approaches:

### Pipeline A: ETL to PostgreSQL
**Extract → Transform → Load** pattern with local database storage. Ideal for:
- Local development and testing
- Fixed infrastructure environments
- On-premise data warehouses

### Pipeline B: ELT to BigQuery
**Extract → Load → Transform** pattern with cloud-native analytics. Ideal for:
- Scalable cloud workloads
- Serverless data warehousing
- Cost-efficient analytics at scale

Both pipelines implement:
- ✅ Automated monthly scheduling
- ✅ Duplicate prevention via MD5 hashing
- ✅ Source file tracking
- ✅ Staging/temporary table patterns
- ✅ Automatic cleanup processes

---

## 📖 Overview

This project demonstrates a production-grade implementation of **Hybrid Data Pipelines** using **Kestra**. It processes the massive [NYC Taxi & Limousine Commission (TLC) Dataset](https://github.com/DataTalksClub/nyc-tlc-data), showcasing two distinct architectural patterns: **ETL** (Extract, Transform, Load) for local PostgreSQL warehousing and **ELT** (Extract, Load, Transform) for cloud-native BigQuery analytics.

Key capabilities implemented:
* ✅ **End-to-End Orchestration:** Managing complex dependency graphs and parallel execution flows for Yellow and Green taxi datasets.
* ✅ **Dynamic Workflows:** Leveraging Jinja2 templating for variables and expressions to handle dynamic file naming and processing logic.
* ✅ **Historical Backfilling:** Automated mechanisms to reliably process and ingest historical data spanning 2019-2021.
* ✅ **Time-Sensitive Scheduling:** Precision scheduling configured with specific timezones (`America/New_York`) to ensure data freshness.
* ✅ **Idempotent Operations:** Robust pipeline design ensuring safe re-runs via `MERGE` (Upsert) strategies and staging tables.

## 🏗 Architecture & Data Flow
File architecture:
```
├── ELT_taxi_to_GCP.yaml       # Cloud Pipeline: Ingests data into GCS & BigQuery (Partitioned/Clustered)
├── ETL_taxi_to_postgres.yaml  # Local Pipeline: Ingests data into Postgres via Staging Tables
├── gcp_setup.yaml             # IaC-like task to provision GCS Buckets & BigQuery Datasets
├── gcp_kv.yaml                # Securely loads GCP Credentials & Configs into Kestra's KV Store
├── docker-compose.yaml        # Infrastructure as Code: Spins up Kestra, Postgres, and pgAdmin
└── README.md                  # Project Documentation
```
## Tech Stack
- **Kestra**: Serves as the central orchestrator, managing the execution lifecycle, scheduling, error handling, and parallel processing of all data tasks.

- **Docker & Docker Compose:** Provides a fully containerized, reproducible environment that isolates the Kestra server, PostgreSQL database, and necessary network configurations.

- **PostgreSQL:** Acts as the local Data Warehouse for the ETL pipeline, demonstrating rigorous data integrity checks via Staging tables and Merge (Upsert) logic.

- **Google Cloud Platform (GCS & BigQuery):** Powers the ELT pipeline; GCS functions as the scalable Data Lake, while BigQuery handles high-performance analytics using External Tables and Partitioning.

## Setup & Installation
1. Clone the Repository
Clone the project to your local machine:
```bash
git clone [https://github.com/ali-cemputer/kestra-etl-elt-pipeline.git](https://github.com/ali-cemputer/kestra-etl-elt-pipeline.git)
cd kestra-etl-elt-pipeline
```

2. Infrastructure Setup (Docker)

Create a .env file in the root directory to configure database credentials and Kestra authentication.
   ```
    # PostgreSQL (NY Taxi Data)
    POSTGRES_USER=root
    POSTGRES_PASSWORD=root
    POSTGRES_DB=ny_taxi
    
    # PgAdmin (Database Management UI)
    PGADMIN_EMAIL=admin@admin.com
    PGADMIN_PASSWORD=root
    
    # Kestra Database (Internal)
    KESTRA_DB_USER=kestra
    KESTRA_DB_PASSWORD=k3str4
    KESTRA_DB_NAME=kestra
    
    # Kestra Admin (UI Login)
    KESTRA_ADMIN_PASSWORD=Admin1234
    
    # Optional: Google Gemini AI Integration
    # If you don't plan to use AI tasks, remove the 'ai' section from Kestra config in docker-compose.yaml
    GEMINI_API_KEY=your_gemini_api_key_here
   ```
   Launch the stack using Docker Compose:
   ```
   docker-compose up -d
   ```
## 3. Google Cloud Configuration (GCP)

This project uses Kestra's KV Store to securely manage GCP credentials, avoiding hardcoded secrets in flow definitions.

### Step A: GCP Console Setup
* Create a new project in Google Cloud Console and copy the **Project ID**.
* Navigate to **IAM & Admin > Service Accounts** and create a service account with **BigQuery Admin** and **Storage Admin** roles.
* Create and download the **JSON Key** for this service account.

### Step B: Configure Kestra KV Store
We use the `gcp_kv.yaml` flow to load your secrets into Kestra's internal storage.

1. Open the `gcp_kv.yaml` file in Kestra UI Editor.
2. Paste your **Project ID** into the `gcp_project_id` task value.
3. Paste the content of your **Service Account JSON** into the `gcp_creds` task value.
4. **Execute the Flow:** This will securely store your credentials as `GCP_PROJECT_ID` and `GCP_CREDS` in the KV Store.

### Step C: Provision Cloud Resources
Run the `gcp_setup.yaml` flow. This automation will:

* ✅ Create the GCS Bucket (Regional).
* ✅ Create the BigQuery Dataset (taxi_dataset).

> **Note:** If the bucket or dataset already exists, the flow will skip creation automatically.

## Pipeline A: Postgres ETL (Local Ingestion)

This pipeline automates the extraction, transformation, and loading (ETL) of NYC Taxi trip data into a local PostgreSQL database.

### Overview

**Flow ID:** `ETL_taxi_to_postgres`  
The pipeline supports both **Yellow** and **Green** taxi datasets and runs on a monthly schedule to automatically ingest new data.

### Features

-  **Automated Data Extraction**: Downloads compressed CSV files from NYC TLC data repository
-  **Dual Taxi Type Support**: Handles both Yellow and Green taxi trip data
-  **Scheduled Execution**: Automatically runs monthly for each taxi type
-  **Duplicate Prevention**: Uses MD5 hashing to ensure data uniqueness
-  **Staging Pattern**: Implements staging tables for data validation before merging
-  **Automatic Cleanup**: Purges temporary files after successful execution

### Pipeline Architecture
```mermaid
graph LR
    A[Extract] --> B[Staging Table]
    B --> C[Validation]
    C --> D[Merge to Production Table]
    D --> E[Cleanup]
```

### Scheduling
The pipeline uses cron-based triggers:

- **Yellow Taxi**: Runs at `10:00 AM on the 1st of every month`
- **Green Taxi**: Runs at `11:00 AM on the 1st of every month`
```yaml
cron: "0 10 1 * *"  # Yellow taxi schedule
cron: "0 11 1 * *"  # Green taxi schedule
```

### Key Pipeline Steps

#### 1. **Set Labels**
Assigns metadata labels to each execution for easier tracking and debugging.

#### 2. **Extract Data**
Downloads the compressed CSV file for the selected taxi type and month:
```
https://github.com/DataTalksClub/nyc-tlc-data/releases/download/{taxi_type}/{file}.csv.gz
```

#### 3. **Conditional Processing**
Based on the selected taxi type (Yellow or Green), the pipeline executes different table schemas and transformations.

#### 4. **Create Tables**
- **Production Table**: Stores the final validated data
- **Staging Table**: Temporary table for data validation

#### 5. **Load to Staging**
Uses PostgreSQL's `COPY` command for high-performance bulk data loading.

#### 6. **Generate Unique IDs**
Creates MD5 hash-based unique identifiers using:
- VendorID
- Pickup datetime
- Dropoff datetime
- Pickup location
- Dropoff location
- Fare amount
- Trip distance

#### 7. **Merge Data**
Uses PostgreSQL `MERGE` statement to:
- Insert new records (not already in production)
- Skip duplicates based on `unique_row_id`

#### 8. **Cleanup**
Purges temporary files from Kestra's internal storage.


### Manual Execution

You can manually trigger the pipeline from Kestra UI:
<img width="1282" height="472" alt="image" src="https://github.com/user-attachments/assets/47abd1a4-5042-4642-9f60-38f6761f50e3" />

1. Navigate to the flow in Kestra UI and go triggers
2. Select taxi type (Yellow or Green) from the dropdown
3. Click **Execute backfill**

### Data Quality Features

- ✅ **Duplicate Detection**: MD5-based unique row identification
- ✅ **Staging Validation**: Data loaded to staging table first
- ✅ **Truncate Before Load**: Staging table is cleared before each run
- ✅ **Merge Logic**: Only new records are inserted into production
- ✅ **File Tracking**: Each record stores the source filename

### Monitoring
in execution section:
<img width="2380" height="43" alt="image" src="https://github.com/user-attachments/assets/c7e8b460-35eb-40ea-8fe2-91a716b18f2a" />

Each execution creates labels for easy filtering:
- `file`: The processed CSV filename
- `taxi`: The taxi type (yellow/green)


## Pipeline B: GCP ELT - Configuration

### Step 1: Configure KV Store

This flow stores GCP credentials and configuration in Kestra's KV Store for secure, reusable access across all pipelines.

**Flow ID:** `gcp-kv`  

#### Stored Variables

| Key | Type | Description |
|-----|------|-------------|
| `GCP_PROJECT_ID` | STRING | Your GCP Project ID |
| `GCP_LOCATION` | STRING | GCP region (e.g., `europe-west1`) |
| `GCP_BUCKET_NAME` | STRING | Cloud Storage bucket name |
| `GCP_DATASET` | STRING | BigQuery dataset name |
| `GCP_CREDS` | JSON | Service Account JSON key |

#### How to Use

1. Open `gcp-kv.yaml` in Kestra UI
2. Update the `value` fields with your GCP details:
   - **gcp_project_id**: Your GCP Project ID
   - **gcp_location**: Your preferred region
   - **gcp_bucket_name**: A globally unique bucket name
   - **gcp_dataset**: BigQuery dataset name
   - **gcp_creds**: Paste your Service Account JSON key
3. Execute the flow once

> **Note:** After execution, these values are securely stored and can be referenced in other flows using `{{ kv('KEY_NAME') }}`.

### Step 2: Provision GCP Resources

This flow automatically creates the required GCP infrastructure using credentials from KV Store.

**Flow ID:** `gcp_setup`  

#### What It Creates

- ✅ **Cloud Storage Bucket** (Regional)
- ✅ **BigQuery Dataset** (`taxi_dataset`)


#### Execution

Run this flow once after configuring KV Store:
```
Kestra UI → Flows → gcp_setup → Execute
```

> **Note:** If resources already exist, the flow completes successfully without making changes.


### Step 3: ELT Pipeline to BigQuery

This pipeline extracts NYC Taxi data, loads it to Cloud Storage, and transforms it in BigQuery using SQL.

**Flow ID:** `ELT_taxi_to_GCP`  

#### Overview

Unlike the ETL approach (transform before load), this pipeline follows the **ELT pattern**: Extract → Load → Transform in BigQuery.

#### Architecture
```mermaid
graph LR
    A[Extract CSV] --> B[Upload to GCS]
    B --> C[Create External Table]
    C --> D[Transform & Add Unique ID]
    D --> E[Merge to Production]
```

#### Key Features

-  **Cloud-Native**: Fully serverless on GCP
-  **Partitioned Tables**: Data partitioned by pickup date for query optimization
-  **External Tables**: Bridge between GCS and BigQuery (no data duplication)
-  **Three-Layer Approach**:
  - **External Table** (`_ext`): Points to CSV in GCS
  - **Temp Table**: Adds unique IDs and filename tracking
  - **Production Table**: Final partitioned table with merged data

#### Scheduling

- **Yellow Taxi**: `10:00 AM EST, 1st of each month`
- **Green Taxi**: `11:00 AM EST, 1st of each month`

#### Pipeline Steps

1. **Extract**: Download compressed CSV from GitHub
2. **Load to GCS**: Upload CSV to Cloud Storage bucket
3. **Create Production Table**: Partitioned by pickup datetime (if not exists)
4. **Create External Table**: Read CSV directly from GCS (temporary bridge)
5. **Transform**: Create temp table with MD5-based unique IDs
6. **Merge**: Insert only new records into production table
7. **Cleanup**: Purge temporary files from Kestra storage

#### Data Quality

- ✅ **Partition Pruning**: Query optimization via date-based partitioning
- ✅ **Duplicate Prevention**: MD5 hash on key fields (VendorID, datetime, locations)
- ✅ **Schema Validation**: Column descriptions and data types enforced
- ✅ **Source Tracking**: Each row stores its source filename

#### BigQuery Table Structure

**Production Tables:**
- `yellow_tripdata` (partitioned by `tpep_pickup_datetime`)
- `green_tripdata` (partitioned by `lpep_pickup_datetime`)

**Temporary Tables** (auto-created per run):
- `{taxi}_tripdata_{yyyy_MM}_ext` (external)
- `{taxi}_tripdata_{yyyy_MM}` (temp with unique IDs)

<img width="652" height="299" alt="image" src="https://github.com/user-attachments/assets/45f79681-b6fa-4c36-9a1a-2c1c5cc547ed" />
<img width="579" height="256" alt="image" src="https://github.com/user-attachments/assets/c167b4e5-4c92-4967-b9be-c984486e5e3d" />

#### Why ELT vs ETL?

| Aspect | ELT (This Pipeline) | ETL (Postgres Pipeline) |
|--------|---------------------|-------------------------|
| **Transform** | In BigQuery (SQL) | In staging tables |
| **Scalability** | Unlimited (serverless) | Limited by PostgreSQL resources |
| **Cost** | Pay per query | Fixed infrastructure |
| **Speed** | Fast for large datasets | Slower for bulk operations |

> **Best Practice:** ELT is preferred for cloud data warehouses (BigQuery, Snowflake) where compute scales automatically.

---

## 📚 Resources

- [Kestra Documentation](https://kestra.io/docs)
- [NYC TLC Trip Data](https://github.com/DataTalksClub/nyc-tlc-data)
- [BigQuery Best Practices](https://cloud.google.com/bigquery/docs/best-practices)
- [DataTalks Data Engineering Zoomcamp](https://github.com/DataTalksClub/data-engineering-zoomcamp/tree/main/02-workflow-orchestration)

---

## 📝 License

This project is part of a data engineering zoomcamp course assignment.

---

**Built with  using Kestra, PostgreSQL, and Google Cloud Platform**
