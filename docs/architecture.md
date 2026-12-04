# Architecture

## Data flow

```mermaid
flowchart LR
    A[IoT Weather Devices] -->|JSON events| B[Azure Event Hubs]
    B -->|Kafka endpoint, SASL_SSL| C[Bronze<br/>streaming_catalog.bronze.weather]
    C -->|from_json + typed schema| D[Silver<br/>streaming_catalog.silver.weather]
    D -->|1-min window + watermark| E[Gold<br/>streaming_catalog.gold.weather_summary]
    E --> F[Power BI Dashboard]
```

## Layers

| Layer | Table | Contents | Write mode |
| --- | --- | --- | --- |
| Bronze | `streaming_catalog.bronze.weather` | Raw binary payload (`body`) + `enqueuedTime` from Event Hubs | Append |
| Silver | `streaming_catalog.silver.weather` | Parsed columns: temperature, humidity, windSpeed, windDirection, precipitation, conditions, timestamp | Append |
| Gold | `streaming_catalog.gold.weather_summary` | 1-minute window `start`/`end` with average temperature, humidity, windSpeed, precipitation | Append (finalized windows after watermark) |

## Event schema (silver)

| Field | Type |
| --- | --- |
| temperature | INT |
| humidity | INT |
| windSpeed | INT |
| windDirection | STRING |
| precipitation | INT |
| conditions | STRING |

Sample event:

```json
{"temperature": 24, "humidity": 60, "windSpeed": 12, "windDirection": "NW", "precipitation": 0, "conditions": "Sunny"}
```

## Design decisions

* **Kafka endpoint instead of the Event Hubs connector** - uses the Kafka client built into Databricks Runtime, so no extra Maven library is required.
* **Medallion architecture** - raw data is preserved in bronze for replay; silver and gold can be rebuilt from it at any time.
* **Checkpoints in Unity Catalog volumes** - each stream keeps its own checkpoint so it restarts from where it stopped with exactly-once guarantees into Delta.
* **Watermarking** - a 1-minute watermark bounds the state kept for windowed aggregation and lets late events within that range still be counted.
* **Secrets management** - the Event Hubs connection string is read from a Databricks secret scope, never stored in code.
