# Databricks notebook source
# MAGIC %md
# MAGIC # Chapter 12: DevOps with Databricks
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ## Databricks Asset Bundle Lifecycle

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1. Create Bundle Skeleton

# COMMAND ----------

databricks bundle init --bundle-name <bundle_name>

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2. Develop Project Locally

# COMMAND ----------

# Generate resource config for an existing job
databricks bundle generate --resource-type job --name <job_name>


# COMMAND ----------

# MAGIC %md
# MAGIC ### 3. Validate Bundle

# COMMAND ----------

databricks bundle validate

# COMMAND ----------

# MAGIC %md
# MAGIC ### 4. Deploy Bundle

# COMMAND ----------

databricks bundle deploy -t <target_environment>

# COMMAND ----------

# MAGIC %md
# MAGIC ### 5. Run Workflow

# COMMAND ----------

databricks bundle run --task <task_name>

# COMMAND ----------

# MAGIC %md
# MAGIC ### 6. Destroy Bundle

# COMMAND ----------

databricks bundle destroy

# COMMAND ----------

# MAGIC %md
# MAGIC ## Manual CI/CD with Databricks Asset Bundles

# COMMAND ----------

pip install wheel
databricks bundle init
databricks bundle validate -p npe -t dev
databricks bundle deploy -p npe -t dev
databricks bundle run -t dev dh_sample_job


# COMMAND ----------

# MAGIC %md
# MAGIC ## Automated CI/CD using GitHub Actions

# COMMAND ----------

# .github/workflows/ci-cd-deployment.yml
name: "Dev Deployment"
concurrency: 1
on:
  pull_request:
    types: [opened, synchronize]
    branches: [main]

jobs:
  deploy:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v3
      - uses: databricks/setup-cli@main
      - run: databricks bundle deploy
        env:
          DATABRICKS_TOKEN: ${{ secrets.SP_TOKEN }}
          DATABRICKS_BUNDLE_ENV: dev

  pipeline_update:
    runs-on: ubuntu-latest
    needs: deploy
    steps:
      - uses: actions/checkout@v3
      - uses: databricks/setup-cli@main
      - run: databricks bundle run my-job --refresh-all
        env:
          DATABRICKS_TOKEN: ${{ secrets.SP_TOKEN }}
          DATABRICKS_BUNDLE_ENV: dev
