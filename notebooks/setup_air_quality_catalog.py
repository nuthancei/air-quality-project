# Databricks notebook source
# COMMAND ----------

# MAGIC %md
# MAGIC # Delhi Air Quality Monitoring System - Unity Catalog Setup
# MAGIC 
# MAGIC This notebook initializes the Unity Catalog hierarchy:
# MAGIC - Catalog: `air_quality` (or parameterized) with comment `'Delhi Air Quality Monitoring System'`
# MAGIC - Schemas:
# MAGIC   - `bronze`: Raw sensor data
# MAGIC   - `silver`: Cleansed and validated data
# MAGIC   - `gold`: Curated AQI metrics
# MAGIC   - `ops`: Pipeline operations
# MAGIC - Managed Volumes:
# MAGIC   - `/Volumes/<catalog>/bronze/landing_files`: CSV ingestion
# MAGIC   - `/Volumes/<catalog>/ops/checkpoints`: Streaming checkpoints
# MAGIC 
# MAGIC All object definitions use `CREATE ... IF NOT EXISTS` for idempotency.

# COMMAND ----------

dbutils.widgets.text("catalog_name", "air_quality", "Catalog Name")
catalog_name = dbutils.widgets.get("catalog_name").strip()
print(f"Target Catalog: {catalog_name}")

# COMMAND ----------

# Create Catalog
spark.sql(f"""
CREATE CATALOG IF NOT EXISTS {catalog_name}
COMMENT 'Delhi Air Quality Monitoring System'
""")
print(f"Catalog '{catalog_name}' verified/created.")

# COMMAND ----------

# Create Schemas
schemas = [
    ("bronze", "Raw sensor data"),
    ("silver", "Cleansed and validated data"),
    ("gold", "Curated AQI metrics"),
    ("ops", "Pipeline operations"),
]

for schema_name, comment in schemas:
    spark.sql(f"""
    CREATE SCHEMA IF NOT EXISTS {catalog_name}.{schema_name}
    COMMENT '{comment}'
    """)
    print(f"Schema '{catalog_name}.{schema_name}' verified/created.")

# COMMAND ----------

# Create Managed Volumes
volumes = [
    (
        "bronze",
        "landing_files",
        "Managed volume for CSV ingestion (/Volumes/{catalog_name}/bronze/landing_files)"
    ),
    (
        "ops",
        "checkpoints",
        "Managed volume for streaming checkpoints (/Volumes/{catalog_name}/ops/checkpoints)"
    ),
]

for schema_name, volume_name, comment_tmpl in volumes:
    comment = comment_tmpl.format(catalog_name=catalog_name)
    spark.sql(f"""
    CREATE VOLUME IF NOT EXISTS {catalog_name}.{schema_name}.{volume_name}
    COMMENT '{comment}'
    """)
    volume_path = f"/Volumes/{catalog_name}/{schema_name}/{volume_name}"
    print(f"Volume '{catalog_name}.{schema_name}.{volume_name}' verified/created at path: {volume_path}")

# COMMAND ----------

print(f"Setup completed successfully for catalog '{catalog_name}'.")
