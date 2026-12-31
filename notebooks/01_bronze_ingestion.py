# Databricks notebook source
# COMMAND ----------

# MAGIC %md
# MAGIC # Bronze Layer Ingestion - Delhi Air Quality Monitoring System
# MAGIC 
# MAGIC This notebook implements the Bronze ingestion layer:
# MAGIC 1. **Ops Metadata (`ops.column_mapping`)**:
# MAGIC    - Maintains mapping from raw sensor source columns to standardized target columns.
# MAGIC    - Columns: `source_column`, `target_column`, `description`, `updated_at`.
# MAGIC    - Idempotently merges 8 pollutant/metadata mappings.
# MAGIC 
# MAGIC 2. **Bronze Raw Ingestion (`bronze.readings_raw`)**:
# MAGIC    - Uses Databricks Auto Loader (`cloudFiles` format) to stream CSV files from `/Volumes/<catalog>/bronze/landing_files/`.
# MAGIC    - Ingests all raw input columns as `STRING`.
# MAGIC    - Appends pipeline audit metadata: `_source_file`, `_ingested_at`, and `_rescued_data`.
# MAGIC    - Checkpoints streaming state at `/Volumes/<catalog>/ops/checkpoints/bronze_readings_raw/`.

# COMMAND ----------

dbutils.widgets.text("catalog_name", "air_quality", "Catalog Name")
catalog_name = dbutils.widgets.get("catalog_name").strip()
print(f"Target Catalog: {catalog_name}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1. Setup Column Mapping Table (`ops.column_mapping`)

# COMMAND ----------

# Create ops.column_mapping table if not exists
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {catalog_name}.ops.column_mapping (
    source_column STRING COMMENT 'Source column name as delivered in raw CSV files',
    target_column STRING COMMENT 'Standardized target column name for downstream layers',
    description STRING COMMENT 'Description and unit of the measurement',
    updated_at TIMESTAMP COMMENT 'Timestamp when mapping was last updated'
)
COMMENT 'Mapping configuration between source sensor columns and standardized schema attributes'
""")
print(f"Table '{catalog_name}.ops.column_mapping' verified/created.")

# COMMAND ----------

# Define 8 pollutant and metadata mappings
mappings_data = [
    ("PM2.5", "pm25", "Particulate Matter <= 2.5 µm concentration (µg/m³)"),
    ("PM10", "pm10", "Particulate Matter <= 10 µm concentration (µg/m³)"),
    ("NO2", "no2", "Nitrogen Dioxide concentration (µg/m³)"),
    ("NH3", "nh3", "Ammonia concentration (µg/m³)"),
    ("SO2", "so2", "Sulfur Dioxide concentration (µg/m³)"),
    ("CO", "co", "Carbon Monoxide concentration (mg/m³)"),
    ("Ozone", "o3", "Ground-level Ozone concentration (µg/m³)"),
    ("Timestamp", "reading_ts", "Sensor observation timestamp in ISO 8601 / RFC 3339 format"),
]

mapping_df = spark.createDataFrame(
    mappings_data,
    ["source_column", "target_column", "description"]
)
mapping_df.createOrReplaceTempView("source_mappings")

# Upsert mappings into ops.column_mapping
spark.sql(f"""
MERGE INTO {catalog_name}.ops.column_mapping AS target
USING source_mappings AS src
ON target.source_column = src.source_column
WHEN MATCHED THEN
    UPDATE SET
        target.target_column = src.target_column,
        target.description = src.description,
        target.updated_at = current_timestamp()
WHEN NOT MATCHED THEN
    INSERT (source_column, target_column, description, updated_at)
    VALUES (src.source_column, src.target_column, src.description, current_timestamp())
""")
print(f"Successfully upserted 8 column mappings into '{catalog_name}.ops.column_mapping'.")

# COMMAND ----------

# Display current column mapping entries
display(spark.table(f"{catalog_name}.ops.column_mapping"))

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2. Auto Loader Ingestion into `bronze.readings_raw`

# COMMAND ----------

from pyspark.sql.functions import col, current_timestamp

landing_path = f"/Volumes/{catalog_name}/bronze/landing_files/"
checkpoint_path = f"/Volumes/{catalog_name}/ops/checkpoints/bronze_readings_raw/"
schema_checkpoint_path = f"/Volumes/{catalog_name}/ops/checkpoints/bronze_readings_raw_schema/"
target_table = f"{catalog_name}.bronze.readings_raw"

print(f"Landing volume path: {landing_path}")
print(f"Checkpoint path: {checkpoint_path}")
print(f"Target table: {target_table}")

# COMMAND ----------

# Read CSV stream using Auto Loader (cloudFiles)
# Infer all incoming payload columns as STRING and capture malformed/unmapped fields into _rescued_data
raw_stream_df = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "csv")
    .option("cloudFiles.schemaLocation", schema_checkpoint_path)
    .option("cloudFiles.inferColumnTypes", "false")
    .option("cloudFiles.rescuedDataColumn", "_rescued_data")
    .option("header", "true")
    .load(landing_path)
)

# Enrich with lineage and audit metadata columns
bronze_df = (
    raw_stream_df
    .withColumn("_source_file", col("_metadata.file_path"))
    .withColumn("_ingested_at", current_timestamp())
)

# COMMAND ----------

# Write streaming data to Delta table bronze.readings_raw
query = (
    bronze_df.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", checkpoint_path)
    .option("mergeSchema", "true")
    .trigger(availableNow=True)
    .toTable(target_table)
)

query.awaitTermination()
print(f"Bronze ingestion query completed successfully for '{target_table}'.")
