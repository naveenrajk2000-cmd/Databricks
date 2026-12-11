# Databricks notebook source
# MAGIC %md
# MAGIC # PROCESS ADDRESSES DATA

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1.Ingest the data into the data lakehouse - bronze_customers

# COMMAND ----------


import dlt
import pyspark.sql.functions as F

# COMMAND ----------

@dlt.table(
    name = 'bronze_addresses',
    comment = 'Raw Addresses data ingested from the source system',
    table_properties = {'quality' : 'bronze'}
)

def create_bronze_addresses():
    return(spark.readStream.format("cloudFiles")
           .option("cloudFiles.format", "csv")
           .option("cloudlFiles.inferColumnTypes", "true")
           .load("/Volumes/gizmobox/landing/operational_data/addresses/")
           .select("*", F.col("_metadata.file_path").alias("input_file_path"),
                   F.current_timestamp().alias("ingestion_timestamp"))
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2.Perform the data quality checks and transform the data as required - silver_addresses_clean

# COMMAND ----------

@dlt.table(
    name = "silver_addresses_clean",
    comment = "cleansed addresses data",
    table_properties = {"quality" : "silver"}
)
@dlt.expect_or_fail("valid_customer_id", "customer_id IS NOT NULL")
@dlt.expect_or_drop("valid_address","address_line_1 IS NOT NULL")
@dlt.expect("valid_postcode","length(postcode) = 5")

def create_silver_addresses_clean():
    return(spark.readStream.table("LIVE.bronze_addresses")
           .select(
               "customer_id",
               "address_line_1",
               "city",
               "state",
               "postcode",
               F.col("created_date").cast("date").alias("created_date")
           ))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3.Apply changes to the Addresses data(SCD Type 2) - Silver_addresses

# COMMAND ----------

dlt.create_streaming_table(
    name = "silver_addresses",
    comment = "SCD Type 2 addresses data",
    table_properties = {"quality" : "silver"}
)

# COMMAND ----------

dlt.apply_changes(
        target = "silver_addresses",
        source = "silver_addresses_clean",
        keys = ["customer_id"],
        sequence_by = "created_date",
        stored_as_scd_type = 2
)