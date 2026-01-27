# Databricks notebook source
# MAGIC %md
# MAGIC # Chapter 6: Data Ingestion & Storage
# MAGIC
# MAGIC This notebook demonstrates patterns for streaming ingestion from Azure Event Hubs into ADLS using Azure Databricks (Spark Structured Streaming), and examples of reading common file formats.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Ingesting streaming data from Azure EventHub to ADLS
# MAGIC
# MAGIC The following example shows how to configure Event Hubs and use Spark Structured Streaming to write incoming events to ADLS (Delta format). **Do not run this cell without replacing the placeholder values with your real Event Hubs and ADLS credentials and setting an appropriate checkpoint location.**

# COMMAND ----------

# Importing necessary libraries
from pyspark.sql import SparkSession
from pyspark.eventhubs import EventHubsConf
from pyspark.sql.functions import col

# Creating Spark session (in Databricks this is typically available as 'spark' already)
spark = SparkSession.builder     .appName("EventHubToADLS")     .getOrCreate()

# --- Replace the placeholders below with your real values ---
eh_namespace = "<EVENT_HUBS_NAMESPACE>"
eh_name = "<EVENT_HUB_NAME>"
eh_sas_key_name = "<SAS_KEY_NAME>"
eh_sas_key_value = "<SAS_KEY_VALUE>"

adls_account_name = "<ADLS_ACCOUNT_NAME>"
adls_container_name = "<ADLS_CONTAINER_NAME>"
adls_path = f"abfss://{adls_container_name}@{adls_account_name}.dfs.core.windows.net/<PATH_TO_RAW>"

checkpoint_location = "/mnt/checkpoints/eventhubs_to_adls"  # replace with a durable path

# Configure Event Hubs connection
connection_string = (
    f"Endpoint=sb://{eh_namespace}.servicebus.windows.net/;"
    f"EntityPath={eh_name};"
    f"SharedAccessKeyName={eh_sas_key_name};"
    f"SharedAccessKey={eh_sas_key_value}"
)

eh_conf = EventHubsConf().setConnectionString(connection_string).setStartingPosition("earliest")  # or use an offset/time

# Load stream from Event Hubs
eventhubs_df = (
    spark
    .readStream
    .format("eventhubs")
    .options(**eh_conf.asOptions())
    .load()
)

# Write to ADLS in Delta format with checkpointing
query = (
    eventhubs_parsed
    .writeStream
    .format("delta")  # You can choose other formats like parquet
    .option("path", adls_path)
    .option("checkpointLocation", checkpoint_location)
    .start()
)

# Wait for the query to terminate
query.awaitTermination()
# query.stop()


# COMMAND ----------

# MAGIC %md
# MAGIC ## Working with different file formats
# MAGIC
# MAGIC Below are examples of how to read common file formats into Spark DataFrames. All of these return a Spark DataFrame.

# COMMAND ----------


# CSV (with header and inferred schema)
df_csv = spark.read.option("header", True).option("inferSchema", True).csv("path_to_csv_file")
display(df_csv.limit(5))

# JSON
df_json = spark.read.option("multiLine", True).json("path_to_json_file")
display(df_json.limit(5))

# AVRO (requires the avro package to be available on the cluster)
df_avro = spark.read.format("avro").load("path_to_avro_file")
display(df_avro.limit(5))

# PARQUET
df_parquet = spark.read.parquet("path_to_parquet_file")
display(df_parquet.limit(5))

# DELTA
df_delta = spark.read.format("delta").load("path_to_delta_table")
display(df_delta.limit(5))


# COMMAND ----------

# MAGIC %md
# MAGIC ## Notes & Next Steps
# MAGIC
# MAGIC - Replace placeholder connection strings and paths with your secure values (use Azure Key Vault or Databricks secrets to avoid hard-coding credentials).
# MAGIC - For production streaming jobs, always configure a durable checkpoint location in ADLS or DBFS.
# MAGIC - Consider schema inference vs. explicit schemas for better performance and reliability.
# MAGIC - In the next chapter we will explore transformation patterns and optimizing storage formats like Delta Lake.