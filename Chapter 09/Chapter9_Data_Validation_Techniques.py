# Databricks notebook source
# MAGIC %md
# MAGIC # Chapter 9: Data Validation Techniques
# MAGIC
# MAGIC This notebook demonstrates common data validation techniques in Databricks using PySpark and shows how to integrate Great Expectations (GX) for automated data validation. Replace placeholder paths and table names before running in your environment.

# COMMAND ----------

# MAGIC %md
# MAGIC # Data Validation techniques

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1) Handling bad / corrupt records
# MAGIC PySpark provides three modes when reading files: `PERMISSIVE`, `DROPMALFORMED`, and `FAILFAST`. Examples below use CSV as sample input. Replace `/path/to/employee_rec.csv` with your actual path.

# COMMAND ----------

# PERMISSIVE mode (default) - corrupt records go to `_corrupt_record` column
employee_perm = spark.read.option("header", True) \
    .option("inferSchema", True) \
    .option("mode", "PERMISSIVE") \
    .csv("/path/to/employee_rec.csv")

print("Schema (PERMISSIVE):")
employee_perm.printSchema()
print("Show sample rows:")
display(employee_perm.limit(10))

print("Rows with corrupt records:")
display(employee_perm.filter(employee_perm["_corrupt_record"].isNotNull()).limit(20))

# COMMAND ----------

# DROPMALFORMED - will drop malformed rows entirely
department_drop = spark.read.option("header", True) \
    .option("inferSchema", True) \
    .option("mode", "DROPMALFORMED") \
    .csv("/path/to/department_rec.csv")

print("Schema (DROPMALFORMED):")
department_drop.printSchema()
display(department_drop.limit(10))

# COMMAND ----------

# FAILFAST - will raise an exception on malformed rows
try:
    employee_fail = spark.read.option("header", True) \
        .option("inferSchema", True) \
        .option("mode", "FAILFAST") \
        .csv("/path/to/employee_rec.csv")
    display(employee_fail.limit(10))
except Exception as e:
    print("Read failed with FAILFAST mode:", str(e))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2) Sanity checks and validation examples
# MAGIC Assume `employee_df` and `department_df` are Delta tables or DataFrames loaded from your storage. Replace paths as needed.

# COMMAND ----------

from pyspark.sql.functions import col, sum as _sum, avg, count, when

# Load example Delta tables (replace paths / table names)
# employee_df = spark.read.format("delta").load("/path/to/employee_rec")
# department_df = spark.read.format("delta").load("/path/to/department_rec")

# For demonstration we'll create small sample DataFrames if tables don't exist
if 'employee_df' not in globals():
    data = [
        (1, "Alice", 30, "Engineering", 70000, "Active", "2020-01-01", None, 101),
        (2, "Bob", 45, "Finance", 120000, "Active", "2018-05-10", None, 102),
        (3, "Charlie", None, "HR", None, "Inactive", "2019-07-15", "2021-01-01", 103),
        (4, "Dave", 17, "Sales", 40000, "Active", "2022-06-01", None, 104),  # age outlier <18
        (5, "Eve", 70, "Engineering", 250000, "Active", "2010-03-01", None, 101) # age outlier >65
    ]
    cols = ["employee_id","employee_name","employee_age","Team","Salary","employee_status","employee_joining_date","employee_exit_date","department_id"]
    employee_df = spark.createDataFrame(data, cols)

if 'department_df' not in globals():
    dept_data = [(101,"Engineering","ENG"), (102,"Finance","FIN"), (103,"HR","HR")]
    department_df = spark.createDataFrame(dept_data, ["department_id","department_name","department_type"])

print("Employee sample:")
display(employee_df)

print("Department sample:")
display(department_df)

# COMMAND ----------

# Count nulls per column
null_counts = employee_df.select([_sum(col(c).isNull().cast("int")).alias(c) for c in employee_df.columns])
print("Null counts per column:")
display(null_counts)

# COMMAND ----------

# Check duplicate employee_id
dup_emp = employee_df.groupBy("employee_id").count().filter("count > 1")
print("Duplicate employee_id (if any):")
display(dup_emp)

# COMMAND ----------

# Value range check for employee_status
valid_status = ["Active","Inactive"]
invalid_status = employee_df.filter(~col("employee_status").isin(valid_status))
print("Invalid employee_status values:")
display(invalid_status)

# department_type check (example set)
valid_dept_types = ["ENG","FIN","HR","OPS"]
invalid_dept = department_df.filter(~col("department_type").isin(valid_dept_types))
print("Invalid department_type values:")
display(invalid_dept)

# COMMAND ----------

# Print schema and attempt a cast check for employee_id (should be integer)
print("Schema:")
employee_df.printSchema()

# Identify rows where employee_id cannot be cast to int (if present)
# (In our sample it's already int, but keeping generic check)
invalid_ids = employee_df.filter(col("employee_id").cast("int").isNull())
print("Rows with invalid employee_id after cast (if any):")
display(invalid_ids)

# COMMAND ----------

# Outlier detection for employee_age
outliers = employee_df.filter((col("employee_age") < 18) | (col("employee_age") > 65))
print("Age outliers (<18 or >65):")
display(outliers)

# COMMAND ----------

# Referential integrity: department_id in employee should exist in department table
invalid_dept_refs = employee_df.join(department_df, on="department_id", how="left_anti")
print("Employee rows with invalid department references:")
display(invalid_dept_refs)

# COMMAND ----------

from pyspark.sql.functions import to_date
# Ensure dates are parsed and compare joining < exit
employee_df2 = employee_df.withColumn("employee_joining_date", to_date(col("employee_joining_date"))) \
                          .withColumn("employee_exit_date", to_date(col("employee_exit_date")))
invalid_dates = employee_df2.filter(col("employee_exit_date").isNotNull() & (col("employee_joining_date") > col("employee_exit_date")))
print("Rows where joining date is after exit date:")
display(invalid_dates)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3) Great Expectations (GX) - Setup & basic usage
# MAGIC This section shows how to install GX, create a basic SparkDFDataset, define expectations, and run a validation. In Databricks it's recommended to install the `great_expectations` package on the cluster or use `%pip install` in the notebook. Adjust paths for Data Docs and checkpoints to DBFS or ADLS as needed.

# COMMAND ----------

# Install Great Expectations (uncomment to run in Databricks if not installed)
# !pip install great_expectations

import great_expectations as ge
from great_expectations.dataset import SparkDFDataset

# Create a GE SparkDFDataset from an existing Spark DataFrame (employee_df)
ge_df = SparkDFDataset(employee_df)

# Define a few expectations
print("Add expectation: employee_id unique")
ge_df.expect_column_values_to_be_unique("employee_id")

print("Add expectation: age between 18 and 65")
ge_df.expect_column_values_to_be_between("employee_age", min_value=18, max_value=65, mostly=0.9)

print("Add expectation: salary not null")
ge_df.expect_column_values_to_not_be_null("Salary")

# Run validation
results = ge_df.validate(result_format="SUMMARY")
print("Validation Results Summary:")
print(results['statistics'])

# COMMAND ----------

# MAGIC %md
# MAGIC ### Creating an Expectation Suite and Checkpoint (example)
# MAGIC The following commands show how one might create suites and checkpoints. In Databricks, you may prefer programmatic APIs and store config on DBFS/ADLS.

# COMMAND ----------

# Example (programmatic) - create a simple expectation suite and validate
from great_expectations.data_context.types.base import DataContextConfig, DatasourceConfig
from great_expectations.data_context import BaseDataContext

# point it to a secure location in DBFS or ADLS, and create expectation suites and checkpoints.
print("For production, create a DataContext persisted on DBFS/ADLS and use Checkpoints for scheduled validation.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4) Automating validation & next steps
# MAGIC - Use Databricks Jobs to schedule notebooks that run GX checkpoints.
# MAGIC - Persist GX Data Docs to DBFS or ADLS to share validation reports.
# MAGIC - Use Databricks Secrets or Key Vault to store credentials and avoid hard-coding.