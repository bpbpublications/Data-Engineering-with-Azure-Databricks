# Databricks notebook source
# MAGIC %md
# MAGIC # Overview of Databricks Free Edition
# MAGIC This notebook demonstrates how to load and analyze the **NYC Taxi** dataset available in Databricks Free Edition.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 1: Loading nyctaxi JSON data

# COMMAND ----------

from pyspark.sql import SparkSession

# Create a Spark session
spark = SparkSession.builder.appName("NYCTaxiAnalysis").getOrCreate()

# Load the JSON files from the nyctaxi dataset
df = spark.read.json("dbfs:/databricks-datasets/nyctaxi/sample/json/")

# Display the schema to understand column names and types
df.printSchema()

# Show the first few rows
display(df)


# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 2: Calculating average fare by vendor

# COMMAND ----------

from pyspark.sql.functions import avg

# Calculate average fare amount per vendor
vendor_fares = (
    df.groupBy("vendorid")
      .agg(avg("fare_amount").alias("avg_fare_amount"))
      .orderBy("avg_fare_amount", ascending=True)
)

# Show the results
vendor_fares.show()
