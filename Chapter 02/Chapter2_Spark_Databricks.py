# Databricks notebook source
# MAGIC %md
# MAGIC # Chapter 2: The World of Apache Spark and Databricks
# MAGIC
# MAGIC This notebook contains runnable examples for the concepts discussed in Chapter 2.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Hello Spark
# MAGIC The following example demonstrates creation of a `SparkSession` and printing the Spark version.

# COMMAND ----------

from pyspark.sql import SparkSession

# Create a SparkSession
spark = SparkSession.builder \
    .appName("Hello Spark") \
    .getOrCreate()

# Print Spark version
print("Spark Version:", spark.version)

# Stop the SparkSession
spark.stop()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Resilient Distributed Datasets (RDD)
# MAGIC RDDs are immutable, fault-tolerant distributed collections. Below is a sample RDD word count example.

# COMMAND ----------

# Word Count using RDDs
# Ensure SparkContext is available in Databricks as 'sc'

# Read a text file and create an RDD
text_file = sc.textFile("path/to/text/file.txt")

# Apply transformations
word_counts = text_file.flatMap(lambda line: line.split(" ")) \
                       .map(lambda word: (word, 1)) \
                       .reduceByKey(lambda a, b: a + b)

# Action to collect results
result = word_counts.collect()

result[:10]  # show sample

# COMMAND ----------

# MAGIC %md
# MAGIC ## DataFrames
# MAGIC A DataFrame is a distributed collection of data organized into named columns.

# COMMAND ----------

from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("DataFrameExample").getOrCreate()

# Creating a DataFrame from a CSV file
df = spark.read.csv("your_file.csv", header=True, inferSchema=True)

# Simple filtering
result_df = df.filter(df["age"] > 21)

result_df.show()

spark.stop()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Dataset API

# COMMAND ----------

from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("DataSetExample").getOrCreate()

df = spark.read.csv("your_file.csv", header=True, inferSchema=True)

# Python does not support Dataset API; this is conceptual only.
# dataset = df.as[(str, int)]  # Not valid in PySpark

df.show()

spark.stop()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Spark SQL
# MAGIC Spark SQL allows us to execute SQL queries on DataFrames.

# COMMAND ----------

from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("SparkSQLExample").getOrCreate()

file_path = "path/to/your/file.csv"
df = spark.read.csv(file_path, header=True, inferSchema=True)

df.createOrReplaceTempView("people")

result = spark.sql("SELECT * FROM people WHERE Age >= 30")
result.show()

spark.stop()