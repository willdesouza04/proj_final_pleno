# Databricks notebook source

# COMMAND ----------

# Create catalog f1
spark.sql("CREATE CATALOG IF NOT EXISTS f1")

# COMMAND ----------

# Create schemas in f1 catalog
spark.sql("CREATE SCHEMA IF NOT EXISTS f1.bronze")
spark.sql("CREATE SCHEMA IF NOT EXISTS f1.silver")
spark.sql("CREATE SCHEMA IF NOT EXISTS f1.gold")

# COMMAND ----------

# Create volume in bronze schema
spark.sql("CREATE VOLUME IF NOT EXISTS f1.bronze.landing")

# COMMAND ----------

# Verify schemas were created
spark.sql("SHOW SCHEMAS IN f1").show()
