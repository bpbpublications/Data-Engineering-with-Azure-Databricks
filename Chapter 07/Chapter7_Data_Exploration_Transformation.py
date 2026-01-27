# Databricks notebook source
# MAGIC %md
# MAGIC # Chapter 7: Data Exploration & Transformation
# MAGIC This notebook covers programming languages in Databricks, reading data from DBFS/ADLS, mounting storage, and applying PySpark transformation techniques.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Reading Data from DBFS
# MAGIC DBFS is a distributed file system in Databricks. Below are examples of reading data as RDD and DataFrame.

# COMMAND ----------

# Reading data as RDD
rdd_data = spark.sparkContext.textFile("/path/to/your/adls/data")

# Reading data as DataFrame
df_parquet = spark.read.format("parquet").load("/mnt/adls/your/data/directory")
display(df_parquet.limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Reading Data from Azure ADLS
# MAGIC Reading directly using ABFSS URI. This is subject to

# COMMAND ----------

# MAGIC %md
# MAGIC ## Mounting ADLS to DBFS
# MAGIC Mounting links ADLS paths into DBFS for easy access.

# COMMAND ----------

# Mount Function
def mountADLSToDBrick(spnAppId, secretValue, tenantId, storageAccountName, fileSystemContainer, dataBricksMountLocation):
    configs = {
        "fs.azure.account.auth.type": "OAuth",
        "fs.azure.account.oauth.provider.type": "org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider",
        "fs.azure.account.oauth2.client.id": spnAppId,
        "fs.azure.account.oauth2.client.secret": secretValue,
        "fs.azure.account.oauth2.client.endpoint": f"https://login.microsoftonline.com/{tenantId}/oauth2/token"
    }

    dbutils.fs.mount(
        source=f"abfss://{fileSystemContainer}@{storageAccountName}.dfs.core.windows.net/",
        mount_point=dataBricksMountLocation,
        extra_configs=configs
    )

# Example call (replace values before running)
# mountADLSToDBrick("SPN-ID", "SPN-SECRET", "TENANT-ID", "STORAGE-ACCOUNT", "CONTAINER", "/mnt/raw")


# COMMAND ----------

# Validate mount
display(dbutils.fs.ls("/mnt"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Data Transformation Techniques

# COMMAND ----------

## Reading the data into dataframe from ADLS

df_emp = spark.read.format("csv") \
  .option("header", "true") \
  .option("inferSchema", "true") \
  .load("/mnt/rawdptest/employees.csv")

display(df_emp)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Data Cleaning & Filtering

# COMMAND ----------

from pyspark.sql.functions import col, avg

# Filter employees with salary > 100000
filtered_df = df_emp.filter(col("Salary") > 100000)
filtered_df.show()

# Drop columns
dropped_df = df_emp.drop("Bonus %", "Last Login Time")
dropped_df.show()

# Fill nulls
average_salary = df_emp.select(avg(col("Salary"))).collect()[0][0]
df_emp_filled = df_emp.fillna({"Team": "Unknown", "Salary": average_salary})
df_emp_filled.show()

# Cast column
df_emp_casted = df_emp.withColumn("Salary", col("Salary").cast("float"))
df_emp_casted.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Data Manipulation & Feature Engineering

# COMMAND ----------

# Select specific columns
selected_df = df_emp.select("First Name", "Gender", "Salary", "Team")
selected_df.show()

# Add new column
df_emp = df_emp.withColumn("Total Compensation", col("Salary") + (col("Salary") * col("Bonus %") / 100))
df_emp.show()

# Explode example
from pyspark.sql.functions import explode, split

sample_data = [("Douglas", "Male", "Marketing,Finance"), ("Maria", "Female", "Finance,Product")]
df_sample = spark.createDataFrame(sample_data, ["First Name", "Gender", "Teams"])

df_sample = df_sample.withColumn("Teams", split(col("Teams"), ","))
exploded_df = df_sample.select("First Name", "Gender", explode(col("Teams")).alias("Team"))
exploded_df.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Join & Aggregation

# COMMAND ----------

# Sample department DataFrame
dept_data = [("Marketing", "MKT"), ("Finance", "FIN"), ("Engineering", "ENG"), ("Sales", "SAL")]
df_dept = spark.createDataFrame(dept_data, ["Team", "DeptCode"])

# Join
joined_df = df_emp.join(df_dept, "Team", "left")
joined_df.show()

# GroupBy
grouped_df = df_emp.groupBy("Team").agg({"Salary": "avg"})
grouped_df.show()

# Pivot / Unpivot
pivot_df = df_emp.groupBy("Team").pivot("Gender").avg("Salary")
pivot_df.show()

unpivot_df = pivot_df.selectExpr("Team", "stack(2, 'Female', Female, 'Male', Male) as (Gender, AvgSalary)")
unpivot_df.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Additional Transformations

# COMMAND ----------

# Distinct
distinct_df = df_emp.distinct()
distinct_df.show()

# Sort descending
sorted_df = df_emp.sort(col("Salary").desc())
sorted_df.show()

# Window function
from pyspark.sql.window import Window
from pyspark.sql.functions import sum as _sum

window_spec = Window.partitionBy("Team").orderBy("Salary").rowsBetween(Window.unboundedPreceding, Window.currentRow)
window_df = df_emp.withColumn("Cumulative_Salary", _sum(col("Salary")).over(window_spec))
window_df.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Custom UDFs

# COMMAND ----------

from pyspark.sql.functions import udf
from pyspark.sql.types import StringType

def categorize_salary(salary):
    if salary > 100000:
        return "High"
    elif salary > 50000:
        return "Medium"
    else:
        return "Low"

categorize_salary_udf = udf(categorize_salary, StringType())
udf_df = df_emp.withColumn("Salary_Category", categorize_salary_udf(col("Salary")))
udf_df.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Understanding Spark Lazy Evaluation
# MAGIC Spark delays execution until an action is invoked. This enables optimization via Catalyst optimizer.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Strategies to Handle Data Schemas
# MAGIC Schema inference vs. explicit schema definition.

# COMMAND ----------

# Schema inference example
df = spark.read.csv("/path/to/file.csv", header=True, inferSchema=True)
df.printSchema()

# Explicit schema
from pyspark.sql.types import StructType, StructField, StringType, IntegerType

schema = StructType([
    StructField("EmployeeID", IntegerType(), True),
    StructField("First Name", StringType(), True),
    StructField("Last Name", StringType(), True),
    StructField("Email", StringType(), True),
    StructField("Salary", IntegerType(), True)
])

df_emp = spark.read.format("csv").option("header", True).schema(schema).load("/path/to/file")
display(df_emp)
df_emp.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Transforming DataFrames into Tables
# MAGIC Temporary views, global views, permanent tables, external tables, managed tables.

# COMMAND ----------

# Temporary view
df_emp.createOrReplaceTempView("temp_emp")
display(spark.sql("SELECT * FROM temp_emp WHERE Salary > 50000"))

# Global temp view
df_emp.createOrReplaceGlobalTempView("global_temp_emp")
display(spark.sql("SELECT * FROM global_temp.global_temp_emp WHERE Salary > 50000"))

# Permanent table
df_emp.write.saveAsTable("permanent_emp")
display(spark.sql("SELECT * FROM permanent_emp WHERE Salary > 50000"))

# External table
df_emp.write.format("parquet").save("/path/to/external/location")
spark.sql("""
CREATE TABLE external_emp
USING PARQUET
LOCATION '/path/to/external/location'
""")
display(spark.sql("SELECT * FROM external_emp WHERE Salary > 50000"))

# Managed table
df_emp.write.mode("overwrite").saveAsTable("managed_emp")
display(spark.sql("SELECT * FROM managed_emp WHERE Salary > 50000"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Persisting Data to Storage Solutions

# COMMAND ----------

# Saving to ADLS
df_emp.write.parquet("abfss://<container>@<storage>.dfs.core.windows.net/path/to/adls/emp_data")
df_emp.write.csv("abfss://<container>@<storage>.dfs.core.windows.net/path/to/adls/emp_data.csv", header=True)
df_emp.write.format("delta").save("abfss://<container>@<storage>.dfs.core.windows.net/path/to/delta/emp_data")

# Saving to DBFS
df_emp.write.parquet("/dbfs/mnt/path/to/dbfs/emp_data")
df_emp.write.csv("/dbfs/mnt/path/to/dbfs/emp_data.csv", header=True)
df_emp.write.format("delta").save("/dbfs/mnt/path/to/delta/emp_data")