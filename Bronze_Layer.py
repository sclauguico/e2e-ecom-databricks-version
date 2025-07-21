# Databricks notebook source
# MAGIC %md
# MAGIC ### Dynamic Capabilities

# COMMAND ----------

dbutils.widgets.text("file_name", "")

# COMMAND ----------

p_file_name = dbutils.widgets.get("file_name")

# COMMAND ----------

# MAGIC %md
# MAGIC For Ingestion Verification 

# COMMAND ----------

df = spark.read.format("parquet").load(f"abfss://source@databrickse2esai.dfs.core.windows.net/{p_file_name}")
row_count = df.count()
print(f"Number of rows: {row_count}")


# COMMAND ----------

# MAGIC %md
# MAGIC ### **Data Reading**

# COMMAND ----------

df = spark.read.format("parquet").load("abfss://bronze@databrickse2esai.dfs.core.windows.net/orders")
df.display()

# COMMAND ----------

df = spark.readStream.format("cloudFiles")\
    .option("cloudFiles.format", "parquet")\
    .option("cloudFiles.schemaLocation", f"abfss://bronze@databrickse2esai.dfs.core.windows.net/checkpoint_{p_file_name}")\
    .load(f"abfss://source@databrickse2esai.dfs.core.windows.net/{p_file_name}")


# COMMAND ----------

# MAGIC %md
# MAGIC ### Data Writing

# COMMAND ----------

df.writeStream.format("parquet")\
    .outputMode("append")\
    .option("checkpointLocation",f"abfss://bronze@databrickse2esai.dfs.core.windows.net/checkpoint_{p_file_name}")\
    .option("path", f"abfss://bronze@databrickse2esai.dfs.core.windows.net/{p_file_name}")\
    .trigger(once=True)\
    .start()

# COMMAND ----------

df = spark.read.format("parquet")\
        .load(f"abfss://bronze@ databrickse2esai.dfs.core.windows.net/{p_file_name}")

df.display

# COMMAND ----------

df = spark.read.format("parquet").load(f"abfss://bronze@databrickse2esai.dfs.core.windows.net/{p_file_name}")
row_count = df.count()
print(f"Number of rows: {row_count}")

# COMMAND ----------

