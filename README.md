# 🛒 E-Commerce Analysis: End-to-End Data Engineering Pipeline

![Python](https://img.shields.io/badge/Python-3.9-3776AB?style=for-the-badge&logo=python&logoColor=white)
![Airflow](https://img.shields.io/badge/Apache%20Airflow-2.10-017EEO?style=for-the-badge&logo=apacheairflow&logoColor=white)
![Spark](https://img.shields.io/badge/Apache%20Spark-3.5-E25A1C?style=for-the-badge&logo=apachespark&logoColor=white)
![Snowflake](https://img.shields.io/badge/Snowflake-Data%20Warehouse-29B5E8?style=for-the-badge&logo=snowflake&logoColor=white)
![Tableau](https://img.shields.io/badge/Tableau-Visualization-E97627?style=for-the-badge&logo=tableau&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Containerization-2496ED?style=for-the-badge&logo=docker&logoColor=white)

## 📌 Summary
**E-Commerce Analysis Project** is a **ELT** pipeline where I **cleaned and modeled** raw data, and then **analyzed** it to provide business insights for the e-commerce market. 

---

## 🏗 Data Architecture
The pipeline follows a modern **Lakehouse** architecture, leveraging **S3** for storage decoupling and **Snowflake** for high-performance warehousing.
```mermaid
graph LR
    A["PostgreSQL<br>(Transactional DB)"] -->|Extract| B(Apache Airflow)
    B -->|Load Raw| C["AWS S3<br>(Raw Layer)"]
    C -->|Transform| D["Apache Spark<br>(PySpark)"]
    D -->|Load Gold| E["AWS S3<br>(Gold Layer)"]
    E -->|Copy Into| F["Snowflake<br>(Data Warehouse)"]
    F -->|Visualize| G["Tableau<br>(Dashboard)"]
```
---

## 🛠 Tech Stack & Impact

| Technology | Role | Why I Used It |
|------------|------|---------------|
| **Apache Airflow** | Orchestration | Automated DAGs for ingestion, transformation, and loading schedules. |
| **Apache Spark** | Transformation | Distributed processing (PySpark) to handle large-scale data cleansing and aggregation efficiently. |
| **AWS S3** | Data Lake | Cost-effective, scalable storage for Raw (CSV) and Gold (Parquet) data layers. |
| **Snowflake** | Data Warehouse | Implemented **Star Schema** (Fact/Dimension) for sub-second analytical queries. |
| **Docker** | Infrastructure | Fully containerized environment ensuring reproducibility across dev/prod. |
| **Tableau** | BI & Analytics | Interactive dashboards for Revenue, Operations, and Customer insights. |

---

## 📂 The Dataset
I utilized the **Brazilian E-Commerce Public Dataset**, covering 100k orders from 2016-2018. The pipeline processes 4 key relational tables:

| Table Name | Description | Key Keys/Fields | Volume |
| :--- | :--- | :--- | :--- |
| **Orders** | Core transactional event data | `order_id`, `customer_id`, `status`, `timestamp` | ~99,441 rows |
| **Order Items** | Granular line items (products) per order | `order_id`, `product_id`, `price`, `freight_value` | ~112,650 rows |
| **Customers** | Customer location and profiles | `customer_id`, `customer_unique_id`, `city`, `state` | ~99,441 rows |
| **Products** | Product attributes and categorization | `product_id`, `category_name`, `weight_g` | ~32,951 rows |


---



## 📊 Final Results (The "Impact")

![Dashboard](docs/final_dashboard.png)

A fully functional **Executive Dashboard** connected live to Snowflake, answering critical business questions:

### 🏆 KPI Highlights
*   **Total Revenue:** **$13.2M**
*   **Total Orders:** **96,478**
*   **On-Time Delivery Rate:** **87.2%**

### 🧠 actionable Insights Found
1.  **Geographic Dominance:** São Paulo (SP) state drives **40% of total revenue**, suggesting a need to optimize logistics hubs there.
2.  **Operational Bottlenecks:** States like **Alagoas (AL)** and **Maranhão (MA)** have >20% late deliveries, identifying candidates for logistics partner review.


## 💻 How to Run

1.  **Start Services**:
    ```bash
    docker-compose up -d       
    cd airflow && docker-compose up -d 
    ```

2.  **Access Airflow**: Open `localhost:8080` (User/Pass: `airflow`/`airflow`)

3.  **Trigger Pipeline**:
    *   ▶️ `01_ingest_postgres_to_s3`
    *   ▶️ `02_transform_data`
    *   ▶️ `03_load_to_snowflake`

---
