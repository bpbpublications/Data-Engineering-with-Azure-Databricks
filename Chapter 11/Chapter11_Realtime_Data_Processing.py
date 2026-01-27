# Databricks notebook source
# MAGIC %md
# MAGIC # Chapter 11: Structured Streaming & Delta Live Tables
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ## Building Real-time Streaming Pipeline
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### Streaming from ADLS

# COMMAND ----------

from pyspark.sql.types import StructType,StructField,StringType,IntegerType,TimestampType

schema = StructType([
    StructField("First Name", StringType(), True),
    StructField("Gender", StringType(), True),
    StructField("Start Date", TimestampType(), True),
    StructField("Last Login Time", StringType(), True),
    StructField("Salary", IntegerType(), True),
    StructField("Bonus %", IntegerType(), True),
    StructField("Senior Management", StringType(), True),
    StructField("Team", StringType(), True)
])

employee_stream = (
    spark.readStream.format("csv")
    .option("header","true")
    .schema(schema)
    .load("/mnt/rawdptest/")
)
display(employee_stream)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Streaming from Azure Event Hub

# COMMAND ----------

import json
from datetime import datetime as dt, timedelta

startOffset = "-1"
endTime = (dt.now()-timedelta(days=1)).strftime("%Y-%m-%dT%H:%M:%S.%fZ")

startingEventPosition = {"offset": startOffset,"seqNo":-1,"enqueuedTime":None,"isInclusive":True}
endingEventPosition   = {"offset": None,"seqNo":-1,"enqueuedTime":endTime,"isInclusive":True}

ehConf={}
ehConf["eventhubs.startingPosition"] = json.dumps(startingEventPosition)
ehConf["eventhubs.endingPosition"]   = json.dumps(endingEventPosition)

connectionString = "Endpoint=sb://...replace...;"
ehConf['eventhubs.connectionString'] = sc._jvm.org.apache.spark.eventhubs.EventHubsUtils.encrypt(connectionString)

stream_df = spark.readStream.format("eventhubs").options(**ehConf).load()
display(stream_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Stream Filtering Example

# COMMAND ----------

query = (
    employee_stream.filter("Salary > 20000")
    .writeStream.outputMode("append")
    .format("delta")
    .option("path","/mnt/processed/employee_stream2/")
    .option("checkpointLocation","/mnt/processed/checkpoints/employee_stream2/")
    .trigger(processingTime="5 seconds")
    .start()
)
query.awaitTermination()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Stream-to-Static Join

# COMMAND ----------

department_static = spark.read.format("csv").option("header",True).load("/mnt/data/department_rec")

enriched_stream = employee_stream.join(department_static,"Team","inner")

query = enriched_stream.writeStream.format("console").outputMode("append").start()
query.awaitTermination()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Delta Live Tables (DLT) Pipeline
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### Bronze Table

# COMMAND ----------

import dlt
import pyspark.sql.functions as F

@dlt.table(comment="Bronze table with raw employee data")
def employee_bronze():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format","csv")
        .option("header","true")
        .load("/mnt/raw/employee_rec/")
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ### Silver Table with Expectations

# COMMAND ----------

@dlt.table(comment="Silver table with validated employee data")
@dlt.expect("salary_positive","salary > 0")
@dlt.expect_or_drop("dept_not_null","department_id IS NOT NULL")
def employee_silver():
    return (
        dlt.read("employee_bronze")
        .withColumn("salary", F.col("salary").cast("double"))
        .withColumn("full_name", F.concat_ws(" ","first_name","last_name"))
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ### Gold Aggregation Table

# COMMAND ----------

@dlt.table(comment="Gold table with department-level aggregates")
def department_gold():
    return (
        dlt.read("employee_silver")
        .groupBy("department_id")
        .agg(
            F.count("employee_id").alias("headcount"),
            F.avg("salary").alias("avg_salary")
        )
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ### Monitoring DLT Pipeline

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT pipeline_name, run_id, state, timestamp
# MAGIC FROM delta_live_tables.pipeline_runs
# MAGIC ORDER BY timestamp DESC