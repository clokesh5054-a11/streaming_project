# Real-Time IoT Weather Streaming Pipeline on Azure Databricks

![Azure](https://img.shields.io/badge/Azure-Event%20Hubs-0078D4?logo=microsoftazure&logoColor=white)
![Databricks](https://img.shields.io/badge/Databricks-Unity%20Catalog-FF3621?logo=databricks&logoColor=white)
![Apache Spark](https://img.shields.io/badge/Apache%20Spark-Structured%20Streaming-E25A1C?logo=apachespark&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-Medallion-00ADD4)
![Python](https://img.shields.io/badge/PySpark-3776AB?logo=python&logoColor=white)
![Power BI](https://img.shields.io/badge/Power%20BI-F2C811?logo=powerbi&logoColor=black)

An end-to-end **real-time data engineering pipeline** that ingests IoT weather telemetry from **Azure Event Hubs**, processes it with **Spark Structured Streaming** on **Azure Databricks**, and stores it in **Delta Lake** using the **Medallion (Bronze / Silver / Gold) architecture** governed by **Unity Catalog**. The aggregated gold layer feeds a **Power BI** dashboard.

## Architecture

```mermaid
flowchart LR
    A[IoT Weather Devices] -->|JSON events| B[Azure Event Hubs]
    B -->|Kafka endpoint| C[(Bronze<br/>raw events)]
    C -->|parse + schema| D[(Silver<br/>clean events)]
    D -->|windowed aggregates| E[(Gold<br/>weather summary)]
    E --> F[Power BI]
```

More detail: [docs/architecture.md](docs/architecture.md)

## Key features

* **Real-time ingestion** from Azure Event Hubs through its Kafka-compatible endpoint (SASL_SSL).
* **Medallion architecture** with separate bronze, silver and gold schemas in Unity Catalog.
* **Incremental processing** - every layer is a Structured Streaming job reading the previous Delta table.
* **Exactly-once delivery** using streaming checkpoints stored in Unity Catalog volumes.
* **Event-time windowing with watermarks** to handle late-arriving data.
* **Secure configuration** - credentials are read from Databricks secret scopes, never hard-coded.

## Tech stack

| Area | Technology |
| --- | --- |
| Ingestion | Azure Event Hubs (Kafka protocol) |
| Processing | Azure Databricks, PySpark, Spark Structured Streaming |
| Storage | Delta Lake on Azure Data Lake Storage Gen2 |
| Governance | Unity Catalog (catalog, schemas, volumes) |
| Visualization | Power BI |

## Repository structure

```
.
|-- README.md
|-- docs/
|   `-- architecture.md              # Data flow, table schemas, design decisions
`-- notebooks/
    |-- 00_setup_unity_catalog       # Catalog, schemas and checkpoint volumes
    |-- 01_bronze_ingestion          # Event Hubs -> bronze Delta table
    |-- 02_silver_transformation     # JSON parsing and typing -> silver
    `-- 03_gold_aggregation          # 1-minute windowed averages -> gold
```

## Pipeline layers

| Layer | Table | Description |
| --- | --- | --- |
| Bronze | `streaming_catalog.bronze.weather` | Raw Event Hubs payload and enqueued time |
| Silver | `streaming_catalog.silver.weather` | Parsed temperature, humidity, wind, precipitation, conditions |
| Gold | `streaming_catalog.gold.weather_summary` | 1-minute average metrics per time window |

## How to run

1. **Azure resources**: create an Azure Databricks workspace (Unity Catalog enabled), an ADLS Gen2 account, and an Event Hubs namespace (Standard tier) with an event hub named `instance_iot`.
2. **Store the secret**: save the Event Hubs connection string in a Databricks secret scope:
   `databricks secrets create-scope eventhub`
   `databricks secrets put-secret eventhub connection-string`
3. **Compute**: Databricks Runtime 15.4 LTS or later (no extra libraries needed).
4. **Run the notebooks in order**: `00` -> `01` -> `02` -> `03`. Each streaming notebook runs continuously.
5. **Send test events** to Event Hubs (for example with the Event Hubs Data Explorer in the Azure portal), using a payload such as:
   `{"temperature": 24, "humidity": 60, "windSpeed": 12, "windDirection": "NW", "precipitation": 0, "conditions": "Sunny"}`
6. **Visualize**: connect Power BI to the gold table using the Azure Databricks connector.

## What I learned

* Designing streaming pipelines with the Medallion architecture on Delta Lake.
* Connecting Spark Structured Streaming to Azure Event Hubs via the Kafka protocol.
* Managing stateful aggregations with event-time windows and watermarks.
* Organizing data and checkpoints with Unity Catalog catalogs, schemas and volumes.
* Handling credentials securely with Databricks secrets.

## Future improvements

* Convert the notebooks into a Lakeflow Spark Declarative Pipeline with data quality expectations.
* Orchestrate and monitor the streams with Lakeflow Jobs.
* Add CI/CD with Declarative Automation Bundles and GitHub Actions.
* Add anomaly alerts (for example, temperature spikes) on the gold layer.

## Author

**C. Lokesh** - [GitHub @clokesh5054-a11](https://github.com/clokesh5054-a11)
