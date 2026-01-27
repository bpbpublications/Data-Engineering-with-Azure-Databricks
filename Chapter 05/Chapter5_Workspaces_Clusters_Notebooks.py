# Databricks notebook source
# MAGIC %md
# MAGIC # Chapter 5: Workspaces, Clusters, Notebooks  
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ## Databricks Utilities (dbutils)
# MAGIC
# MAGIC Databricks utilities, commonly referred to as **dbutils**, is a powerful set of utilities for simplifying  
# MAGIC data management, automation, and interactions inside Databricks.
# MAGIC

# COMMAND ----------

## dbutils File System API

### Examples:

# List files in a directory in DBFS
dbutils.fs.ls("/mnt/data")

# Preview the contents of a file in DBFS
dbutils.fs.head("/mnt/data/sales_data.csv")

# Copy a file from DBFS to local file system
dbutils.fs.cp("/mnt/data/sales_data.csv", "file:/tmp/sales_data.csv")


# COMMAND ----------

## Notebook & Job Automation

### Examples:

# Run a notebook with parameters
dbutils.notebook.run("/path/to/notebook", timeout_seconds=3600, arguments={"param1": "value1"})

# Sequential execution
dbutils.notebook.run("/path/to/first_notebook")
dbutils.notebook.run("/path/to/second_notebook")


# COMMAND ----------

## Widgets in Databricks
## Widgets allow interactive parameterization in notebooks.

### Example:
dbutils.widgets.text("input_w", "default", "Enter value")
dbutils.widgets.get("input_w")
