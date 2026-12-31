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
# MAGIC All object definitions check for existence before creating and use `CREATE ... IF NOT EXISTS` for idempotency.

# COMMAND ----------

dbutils.widgets.text("catalog_name", "air_quality", "Catalog Name")
catalog_name = dbutils.widgets.get("catalog_name").strip()
print(f"Target Catalog: {catalog_name}")

# COMMAND ----------

# Helper verification functions
def check_catalog_exists(name: str) -> bool:
    try:
        catalogs = [row[0] for row in spark.sql(f"SHOW CATALOGS LIKE '{name}'").collect()]
        return name in catalogs
    except Exception as e:
        print(f"Checking catalog existence for '{name}': {e}")
        return False

def check_schema_exists(cat_name: str, sch_name: str) -> bool:
    try:
        schemas = [row[0] for row in spark.sql(f"SHOW SCHEMAS IN {cat_name} LIKE '{sch_name}'").collect()]
        return sch_name in schemas
    except Exception as e:
        print(f"Checking schema existence for '{cat_name}.{sch_name}': {e}")
        return False

def check_volume_exists(cat_name: str, sch_name: str, vol_name: str) -> bool:
    try:
        volumes = [row[0] for row in spark.sql(f"SHOW VOLUMES IN {cat_name}.{sch_name} LIKE '{vol_name}'").collect()]
        return vol_name in volumes
    except Exception as e:
        print(f"Checking volume existence for '{cat_name}.{sch_name}.{vol_name}': {e}")
        return False

# COMMAND ----------

# Setup Catalog with error handling and existence check
try:
    if check_catalog_exists(catalog_name):
        print(f"Catalog '{catalog_name}' already exists.")
    else:
        print(f"Creating catalog '{catalog_name}'...")

    spark.sql(f"""
    CREATE CATALOG IF NOT EXISTS {catalog_name}
    COMMENT 'Delhi Air Quality Monitoring System'
    """)
    print(f"✓ Catalog ready: {catalog_name}")
    print("✓ Catalog ready")
except Exception as e:
    raise RuntimeError(f"Failed to create or verify catalog '{catalog_name}': {e}")

# COMMAND ----------

# Setup Schemas with error handling and existence check
schemas = [
    ("bronze", "Raw sensor data"),
    ("silver", "Cleansed and validated data"),
    ("gold", "Curated AQI metrics"),
    ("ops", "Pipeline operations"),
]

for schema_name, comment in schemas:
    full_schema_name = f"{catalog_name}.{schema_name}"
    try:
        if check_schema_exists(catalog_name, schema_name):
            print(f"Schema '{full_schema_name}' already exists.")
        else:
            print(f"Creating schema '{full_schema_name}'...")

        spark.sql(f"""
        CREATE SCHEMA IF NOT EXISTS {full_schema_name}
        COMMENT '{comment}'
        """)
        print(f"✓ Schema ready: {schema_name}")
        print("✓ Schema ready")
    except Exception as e:
        raise RuntimeError(f"Failed to create or verify schema '{full_schema_name}': {e}")

# COMMAND ----------

# Setup Managed Volumes with error handling and verification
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
    full_volume_name = f"{catalog_name}.{schema_name}.{volume_name}"
    comment = comment_tmpl.format(catalog_name=catalog_name)
    try:
        if check_volume_exists(catalog_name, schema_name, volume_name):
            print(f"Volume '{full_volume_name}' already exists.")
        else:
            print(f"Creating volume '{full_volume_name}'...")

        spark.sql(f"""
        CREATE VOLUME IF NOT EXISTS {full_volume_name}
        COMMENT '{comment}'
        """)

        # Verify volume exists using DESCRIBE VOLUME
        spark.sql(f"DESCRIBE VOLUME {full_volume_name}").collect()
        print(f"✓ Volume ready: {volume_name}")
        print("✓ Volume ready")
    except Exception as e:
        raise RuntimeError(f"Failed to create or verify volume '{full_volume_name}': {e}")

# COMMAND ----------

# Final verification: list landing volume path with dbutils.fs.ls() to confirm accessibility
landing_volume_path = f"/Volumes/{catalog_name}/bronze/landing_files"
print(f"Verifying accessibility of volume path: {landing_volume_path}")

try:
    dbutils.fs.ls(landing_volume_path)
    print(f"✓ Volume path '{landing_volume_path}' is accessible and verified.")
except Exception as e:
    raise RuntimeError(
        f"Volume path '{landing_volume_path}' is not accessible. Error: {e}\n"
        "Please verify that Unity Catalog is enabled, you have USE CATALOG, USE SCHEMA, and "
        f"CREATE VOLUME / READ VOLUME permissions on '{catalog_name}.bronze', and that the volume "
        "has been properly initialized before proceeding."
    )

# COMMAND ----------

print(f"Setup completed successfully for catalog '{catalog_name}'.")
