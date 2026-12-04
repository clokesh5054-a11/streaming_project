# Databricks notebook source
# MAGIC %md
# MAGIC # Real-time Data Processing with Azure Databricks (and Event Hubs)
# MAGIC
# MAGIC This notebook demonstrates the below architecture to build real-time data pipelines.
# MAGIC ![Solution Architecture](https://raw.githubusercontent.com/malvik01/Real-Time-Streaming-with-Azure-Databricks/main/Azure%20Solution%20Architecture.png)
# MAGIC
# MAGIC
# MAGIC - Data Sources: Streaming data from IoT devices or social media feeds. (Simulated in Event Hubs)
# MAGIC - Ingestion: Azure Event Hubs for capturing real-time data.
# MAGIC - Processing: Azure Databricks for stream processing using Structured Streaming.
# MAGIC - Storage: Processed data stored Azure Data Lake (Delta Format).
# MAGIC - Visualisation: Data visualized using Power BI.
# MAGIC
# MAGIC
# MAGIC ### Azure Services Required
# MAGIC - Databricks Workspace (Unity Catalog enabled)
# MAGIC - Azure Data Lake Storage (Premium)
# MAGIC - Azure Event Hub (Standard Tier)
# MAGIC
# MAGIC ### Azure Databricks Configuration Required
# MAGIC - Single Node Compute Cluster: `15.4 LTS (includes Apache Spark 3.3.2, Scala 2.12)`
# MAGIC - Maven Library installed on Compute Cluster: `com.microsoft.azure:azure-eventhubs-spark_2.12:2.3.22`

# COMMAND ----------

# MAGIC %md
# MAGIC Importing the libraries.

# COMMAND ----------

from pyspark.sql.functions import *
from pyspark.sql.types import *

# COMMAND ----------

# MAGIC %pip install pyspark

# COMMAND ----------

# MAGIC %pip install pyspark==3.5.3

# COMMAND ----------

import pyspark
from pyspark.sql import SparkSession
from pyspark.sql.functions import *

print(pyspark.__version__)

# COMMAND ----------

spark

# COMMAND ----------

# MAGIC %md
# MAGIC The code block below creates the catalog and schemas for our solution. 
# MAGIC
# MAGIC The approach utilises a multi-hop data storage architecture (medallion), consisting of bronze, silver, and gold schemas within a 'streaming' catalog. 

# COMMAND ----------

# MAGIC %sql
# MAGIC /*
# MAGIC SELECT current_catalog();
# MAGIC SELECT current_metastore();
# MAGIC SELECT current_schema();
# MAGIC SELECT current_user();
# MAGIC SELECT current_database();
# MAGIC SHOW CATALOGS;
# MAGIC SHOW SCHEMAS;
# MAGIC SHOW STORAGE CREDENTIALS;
# MAGIC SHOW EXTERNAL LOCATIONS;
# MAGIC DESCRIBE CATALOG EXTENDED <catalog name>;  -- gives full details about that catalog
# MAGIC
# MAGIC SHOW GRANTS ON VOLUME <catalog name>.<schema name>.<volume name>;
# MAGIC
# MAGIC SHOW GRANTS ON SCHEMA <catalog name>.<schema name>;
# MAGIC SHOW GRANTS ON CATALOG <catalog name>;
# MAGIC DESCRIBE VOLUME <catalog name>.<schema name>.<volume name>;
# MAGIC
# MAGIC SHOW VOLUMES IN <catalog name>.<schema name>;
# MAGIC
# MAGIC DROP CATALOG <catalog name> CASCADE;
# MAGIC */

# COMMAND ----------

# MAGIC %md
# MAGIC ### Create Medallion architecture structure from Azure Databricks UI 
# MAGIC ##### 1. create catalog: streaming
# MAGIC ##### 2. under streaming create schemas(bronze, silver, gold)

# COMMAND ----------

# MAGIC %md
# MAGIC #### Bronze Layer

# COMMAND ----------

# MAGIC %md
# MAGIC Set up Azure Event hubs connection string.

# COMMAND ----------

# Config
# Replace with your Event Hub namespace, name, and key
connectionString = "Endpoint=sb://eventhubproject.servicebus.windows.net/;SharedAccessKeyName=databricksaccess;SharedAccessKey=<YOUR_SHARED_ACCESS_KEY>;EntityPath=instance_iot"
eventHubconsumerGroup = 'iotconsumergroup'
eventHubName = "instance_iot"

ehConf = {
  'eventhubs.connectionString' : connectionString,
  'eventhubs.consumerGroup': eventHubconsumerGroup,
  'eventhubs.eventHubName': eventHubName
}

# COMMAND ----------

# MAGIC %md
# MAGIC Reading and writing the stream to the bronze layer.

# COMMAND ----------

# DBTITLE 1,Read Event Hub stream to bronze
# Reading stream: Load data from Azure Event Hub into DataFrame 'df' using the previously configured settings
df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "eventhubproject.servicebus.windows.net:9093") \
    .option("subscribe", eventHubName) \
    .option("kafka.security.protocol", "SASL_SSL") \
    .option("kafka.sasl.mechanism", "PLAIN") \
    .option("kafka.sasl.jaas.config", f'kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule required username="$ConnectionString" password="{connectionString}";') \
    .load() \
    .select(col("value").alias("body"), col("timestamp").alias("enqueuedTime"))

# Displaying stream: Show the incoming streaming data for visualization and debugging purposes
dbutils.fs.rm("/Volumes/streaming_catalog/bronze/checkpointinfo_volume/weather_display", recurse=True)
display(df, checkpointLocation = "/Volumes/streaming_catalog/bronze/checkpointinfo_volume/weather_display")
#display(df)
# Writing stream: Persist the streaming data to a Delta table 'streaming.bronze.weather' in 'append' mode with checkpointing
df.writeStream\
    .option("checkpointLocation", "/Volumes/streaming_catalog/bronze/checkpointinfo_volume/weather")\
    .outputMode("append")\
    .format("delta")\
    .toTable("streaming_catalog.bronze.weather")

# COMMAND ----------

# MAGIC %md
# MAGIC #### Silver Layer

# COMMAND ----------

# MAGIC %md
# MAGIC Defining the schema for the JSON object.

# COMMAND ----------

# Defining the schema for the JSON object

json_schema = StructType([
    StructField("temperature", IntegerType()),
    StructField("humidity", IntegerType()),
    StructField("windSpeed", IntegerType()),
    StructField("windDirection", StringType()),
    StructField("precipitation", IntegerType()),
    StructField("conditions", StringType())
])

# COMMAND ----------

# MAGIC %md
# MAGIC Reading, transforming and writing the stream from the bronze to the silver layer.

# COMMAND ----------

# DBTITLE 1,Bronze to silver stream
# Reading and Transforming: Load streaming data from the 'streaming.bronze.weather' Delta table, cast 'body' to string, parse JSON, and select specific fields
df = spark.readStream\
    .format("delta")\
    .table("streaming_catalog.bronze.weather")\
    .withColumn("body", col("body").cast("string"))\
    .withColumn("body",from_json(col("body"), json_schema))\
    .select("body.temperature", "body.humidity", "body.windSpeed", "body.windDirection", "body.precipitation", "body.conditions", col("enqueuedTime").alias('timestamp'))

# Displaying stream: Visualize the transformed data in the DataFrame for verification and analysis
#display(df)

# Writing stream: Save the transformed data to the 'streaming.silver.weather' Delta table in 'append' mode with checkpointing for data reliability
df.writeStream\
    .option("checkpointLocation", "/Volumes/streaming_catalog/silver/checkpointinfo_volume/weather")\
    .outputMode("append")\
    .format("delta")\
    .toTable("streaming_catalog.silver.weather")

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from streaming_catalog.silver.weather

# COMMAND ----------

# MAGIC %md
# MAGIC #### Gold Layer

# COMMAND ----------

# MAGIC %md
# MAGIC Reading, aggregating and writing the stream from the silver to the gold layer.

# COMMAND ----------

# Aggregating Stream: Read from 'streaming.silver.weather', apply watermarking and windowing, and calculate average weather metrics
df = spark.readStream\
    .format("delta")\
    .table("streaming_catalog.silver.weather")\
    .withWatermark("timestamp", "1 minutes") \
    .groupBy(window("timestamp", "1 minutes")) \
    .agg(avg("temperature").alias('temperature'), avg("humidity").alias('humidity'), avg("windSpeed").alias('windSpeed'), avg("precipitation").alias('precipitation'))\
	.select('window.start', 'window.end', 'temperature', 'humidity', 'windSpeed', 'precipitation')

# Displaying Aggregated Stream: Visualize aggregated data for insights into weather trends
#display(df)

# Writing Aggregated Stream: Store the aggregated data in 'streaming.gold.weather_aggregated' with checkpointing for data integrity
df.writeStream\
    .option("checkpointLocation", "/Volumes/streaming_catalog/gold/checkpointinfo_volume/weather")\
    .outputMode("append")\
    .format("delta")\
    .toTable("streaming_catalog.gold.weather_summary")

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from streaming_catalog.gold.weather_summary