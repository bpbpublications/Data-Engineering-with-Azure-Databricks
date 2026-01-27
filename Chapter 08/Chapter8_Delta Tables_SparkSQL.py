# Databricks notebook source
# MAGIC %md
# MAGIC # Chapter 8: Delta Tables & Spark SQL
# MAGIC This notebook covers creating Delta tables, managing them, Spark SQL exploration & transformations, and optimization techniques. It's Databricks-ready. Replace placeholders (paths, DB names, credentials) before running.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Notebook contents
# MAGIC 1. Create Delta tables (SQL)
# MAGIC 2. Create Delta tables from DataFrames (PySpark)
# MAGIC 3. Create Delta tables from existing tables (CTAS)
# MAGIC 4. RBAC examples (GRANT/REVOKE)
# MAGIC 5. ACID + OCC explanation (notes)
# MAGIC 6. Spark SQL: querying, filtering, sorting
# MAGIC 7. Aggregations
# MAGIC 8. Data modification (UPDATE / DELETE)
# MAGIC 9. Joins (inner, left, self)
# MAGIC 10. Subqueries & CTEs
# MAGIC 11. CASE and analytical functions (window)
# MAGIC 12. Time travel examples
# MAGIC 13. Delta optimization: predicate pushdown, bloom filter, OPTIMIZE/ZORDER, caching, AQE, auto-optimize/compact, VACUUM
# MAGIC 14. Notes and best practices
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1) Creating Delta tables (SQL)
# MAGIC Create a simple Delta table and insert a row. Run these cells in a SQL notebook or prepend `%sql` in a Python cell in Databricks.

# COMMAND ----------

## Create a simple Delta table
CREATE TABLE IF NOT EXISTS demo_delta_table (
  empId INT,
  empName STRING,
  description STRING
)
USING DELTA
LOCATION 'dbfs:/mnt/dharmendra0393/demo_delta_table';


# COMMAND ----------

## Insert sample row
INSERT INTO demo_delta_table VALUES
(1, 'Dharmendra Pratap Singh', 'Inserting sample data into the demo_delta_table');


# COMMAND ----------

## Create a partitioned Delta table
CREATE TABLE IF NOT EXISTS partitioned_delta_table (
  id INT, name STRING, city STRING
)
USING DELTA
PARTITIONED BY (city);


# COMMAND ----------

DESCRIBE DETAIL partitioned_delta_table;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2) Creating Delta tables from DataFrames (PySpark)
# MAGIC Read CSV, curate and write as a Delta table. Replace the input path and table name before running.

# COMMAND ----------

# Read a CSV and write to Delta (replace paths & table name)
df_emp = spark.read.format("csv") \
    .option("header","true") \
    .option("inferSchema","true") \
    .load("/mnt/rawdptest/employees.csv")

display(df_emp.limit(10))

# Curate columns and write as a managed Delta table
curated_emp_df = df_emp.selectExpr(
    "`First Name` as FirstName",
    "Gender",
    "`Start Date` as StartDate",
    "Salary",
    "Team"
)
display(curated_emp_df.limit(10))

# Save as a managed Delta table (database.table_name)
curated_emp_df.write.format("delta").mode("overwrite").saveAsTable("default.emp_curated")


# COMMAND ----------

# Alternatively, write partitioned Delta files (external)
curated_emp_df.write.format("delta") \
  .partitionBy("Team") \
  .mode("overwrite") \
  .save("/mnt/delta/emp_curated_partitioned")


# COMMAND ----------

# MAGIC %md
# MAGIC ## 3) Creating Delta table from an existing table (CTAS)

# COMMAND ----------

## Create a Delta table from existing source table
CREATE TABLE IF NOT EXISTS my_new_table
USING DELTA
AS SELECT * FROM my_source_table;


# COMMAND ----------

# MAGIC %md
# MAGIC ## 4) Spark SQL — Querying, Filtering, Sorting
# MAGIC Assumes `employee_rec` and `department_rec` Delta tables exist in your catalog. Run in a SQL cell.

# COMMAND ----------

SELECT * FROM employee_rec LIMIT 20;

# COMMAND ----------

SELECT * FROM employee_rec WHERE department_id = 1 AND salary > 50000;

# COMMAND ----------

SELECT * FROM employee_rec ORDER BY salary DESC, last_name ASC LIMIT 50;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5) Aggregations

# COMMAND ----------

SELECT department_id, COUNT(*) AS employee_count
FROM employee_rec
GROUP BY department_id;

# COMMAND ----------

SELECT department_id, AVG(salary) AS average_salary
FROM employee_rec
GROUP BY department_id;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6) Data modification (UPDATE / DELETE)
# MAGIC Delta supports UPDATE and DELETE with ACID guarantees.

# COMMAND ----------

UPDATE employee_rec SET salary = 65000 WHERE employee_id = 3;

# COMMAND ----------

DELETE FROM employee_rec WHERE employee_id = 5;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7) Joins

# COMMAND ----------

## Inner Join
SELECT e.first_name, e.last_name, d.department_name
FROM employee_rec e
JOIN department_rec d
ON e.department_id = d.department_id
LIMIT 50;

# COMMAND ----------

## Left Join
SELECT e.first_name, e.last_name, d.department_name
FROM employee_rec e
LEFT JOIN department_rec d
ON e.department_id = d.department_id
LIMIT 50;

# COMMAND ----------

## Self Join for manager name
SELECT e1.first_name, e2.first_name AS manager_name
FROM employee_rec e1
JOIN employee_rec e2
ON e1.manager_id = e2.employee_id
LIMIT 50;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8) Subqueries & Common Table Expressions (CTEs)

# COMMAND ----------

## Subquery example
SELECT department_id, AVG(salary) AS average_salary
FROM employee_rec
WHERE department_id IN (
  SELECT department_id FROM department_rec WHERE department_name != 'Engineering'
)
GROUP BY department_id;

# COMMAND ----------

## CTE example
WITH high_salaries AS (
  SELECT * FROM employee_rec WHERE salary > 70000
)
SELECT * FROM high_salaries LIMIT 50;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9) CASE statements & Analytical (Window) functions

# COMMAND ----------

## CASE example
SELECT employee_id, first_name, last_name,
  CASE WHEN salary > 70000 THEN 'High Salary' ELSE 'Low Salary' END AS salary_category
FROM employee_rec
LIMIT 50;

# COMMAND ----------

## Analytical function: ranking
SELECT *,
  ROW_NUMBER() OVER (ORDER BY salary DESC) AS salary_rank
FROM employee_rec
LIMIT 100;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 10) Time Travel (Delta)
# MAGIC Query previous versions using VERSION AS OF or TIMESTAMP AS OF.

# COMMAND ----------

SELECT * FROM employee_rec VERSION AS OF 2 WHERE employee_id = 3;

# COMMAND ----------

SELECT * FROM my_delta_table TIMESTAMP AS OF '2023-01-01';

# COMMAND ----------

# MAGIC %md
# MAGIC ## Delta table optimization techniques
# MAGIC Covers predicate pushdown, bloom filters, OPTIMIZE/ZORDER, caching, AQE, auto optimize/compact, VACUUM.
# MAGIC
# MAGIC **Note:** some commands (OPTIMIZE, ZORDER) are Databricks-specific and may require Databricks runtime.

# COMMAND ----------

# Predicate pushdown - enable (Parquet filter pushdown)
spark.conf.set("spark.sql.parquet.filterPushdown", "true")
print("Parquet filter pushdown enabled:", spark.conf.get("spark.sql.parquet.filterPushdown"))

# COMMAND ----------

# Enable bloom filter skipping (Databricks setting)
try:
    spark.conf.set("spark.databricks.io.skipping.bloomFilter.enabled", "true")
    print("Bloom filter skipping enabled")
except Exception as e:
    print("Setting not available on this runtime:", e)

# COMMAND ----------

## OPTIMIZE to compact small files (Databricks)
OPTIMIZE employee_rec;


# COMMAND ----------

## OPTIMIZE with ZORDER (Databricks)
OPTIMIZE employee_rec
WHERE date >= current_timestamp() - INTERVAL 1 day
ZORDER BY (city);


# COMMAND ----------

## Cache a table or query result
CACHE SELECT * FROM employee_rec;


# COMMAND ----------

# Enable Adaptive Query Execution (AQE)
spark.conf.set("spark.sql.adaptive.enabled", "true")
print("Adaptive Query Execution enabled:", spark.conf.get("spark.sql.adaptive.enabled"))

# COMMAND ----------

# Enable auto-optimization and auto-compaction (Databricks settings)
spark.conf.set("spark.databricks.delta.optimizeWrite", "true")
spark.conf.set("spark.databricks.delta.autoCompact", "true")
print("Auto optimize and auto compact settings applied (if supported).")

# COMMAND ----------

## Remove old files and unreachable data (VACUUM) - set retention as needed
VACUUM delta.`/path/to/delta-table` RETAIN 168 HOURS;


# COMMAND ----------

# MAGIC
# MAGIC %md
# MAGIC ## Managing Access 
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Grant and revoke permissions (example)
# MAGIC GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE demo_delta_table TO `user@example.com`;
# MAGIC REVOKE SELECT ON TABLE demo_delta_table FROM `user@example.com`;
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC **Best practices:** follow least privilege, periodic reviews, separation of duties, and data classification.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ## 14) Notes & Best Practices
# MAGIC - **Use explicit schemas** for production pipelines where possible to avoid inference issues.
# MAGIC - **Always configure durable checkpointing** for streaming.
# MAGIC - **Use Databricks secrets / Key Vault** for credentials instead of hard-coding.
# MAGIC - **Optimize small files** with OPTIMIZE and ZORDER for read-heavy workloads.
# MAGIC - **Regularly VACUUM** to remove old files, but ensure retention period is appropriate.
# MAGIC - **Follow RBAC** and least-privilege access patterns.