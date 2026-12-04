# streaming_project

Real-time weather data streaming on Azure Databricks: Azure Event Hubs (via Kafka endpoint) -> bronze -> silver -> gold Delta tables in `streaming_catalog`.

Note: set your Event Hub `SharedAccessKey` in `Realtime_Streaming_Notebook` (placeholder `<YOUR_SHARED_ACCESS_KEY>`), preferably via a Databricks secret.
