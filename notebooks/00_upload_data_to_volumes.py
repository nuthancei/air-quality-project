# Databricks notebook source
# COMMAND ----------

# MAGIC %md
# MAGIC # 00. Upload Station Data to Landing Volume
# MAGIC 
# MAGIC This notebook discovers raw CAAQMS CSV files in the project `data/` directory
# MAGIC and copies them to the Unity Catalog landing volume:
# MAGIC `/Volumes/<catalog_name>/bronze/landing_files/` using `dbutils.fs.cp`.
# MAGIC 
# MAGIC Expected stations (6 files):
# MAGIC - `anand_vihar_2024_25.csv`
# MAGIC - `ito_2024_25.csv`
# MAGIC - `shadipur_2024_25.csv`
# MAGIC - `ihbas_2024_25.csv`
# MAGIC - `sirifort_2024_25.csv`
# MAGIC - `sri_aurobindo_marg_2024_25.csv`

# COMMAND ----------

import os
import glob

# COMMAND ----------

# Widgets for parameterization
dbutils.widgets.text("catalog_name", "air_quality", "Catalog Name")
catalog_name = dbutils.widgets.get("catalog_name").strip()

print(f"Target Catalog: {catalog_name}")

# COMMAND ----------

# Destination path in Unity Catalog managed volume
destination_volume_path = f"/Volumes/{catalog_name}/bronze/landing_files"
print(f"Target landing volume: {destination_volume_path}")

# COMMAND ----------

# Candidate source directories for the data/ folder
# Supports execution from Databricks Repos / Git folders, local filesystem, or DBFS mounts
possible_source_dirs = [
    os.path.abspath(os.path.join(os.getcwd(), "..", "data")),
    os.path.abspath(os.path.join(os.getcwd(), "data")),
    "/Workspace/Repos/data",
    "/databricks/driver/data"
]

source_dir = None
for candidate in possible_source_dirs:
    if os.path.exists(candidate) and os.path.isdir(candidate):
        csv_check = glob.glob(os.path.join(candidate, "*.csv"))
        if len(csv_check) > 0:
            source_dir = candidate
            break

if not source_dir:
    # Fallback to relative data path
    source_dir = os.path.abspath("data")

print(f"Resolved source directory: {source_dir}")

# COMMAND ----------

# Expected station files
expected_files = [
    "anand_vihar_2024_25.csv",
    "ito_2024_25.csv",
    "shadipur_2024_25.csv",
    "ihbas_2024_25.csv",
    "sirifort_2024_25.csv",
    "sri_aurobindo_marg_2024_25.csv",
]

# Discover available CSV files
if os.path.exists(source_dir):
    discovered_files = [f for f in os.listdir(source_dir) if f.endswith(".csv")]
else:
    discovered_files = []

print(f"Discovered {len(discovered_files)} CSV files in '{source_dir}':")
for f in discovered_files:
    print(f"  - {f}")

# COMMAND ----------

# Ensure target landing volume directory exists
try:
    dbutils.fs.mkdirs(destination_volume_path)
    print(f"Verified landing directory: {destination_volume_path}")
except Exception as e:
    print(f"Warning: Could not create/verify directory via dbutils: {e}")

# Copy CSV files to Volume
successful_copies = []
failed_copies = []

files_to_copy = discovered_files if discovered_files else expected_files

for filename in sorted(files_to_copy):
    src_local_path = os.path.join(source_dir, filename)
    dest_path = f"{destination_volume_path}/{filename}"
    
    # Format source URI for dbutils:
    # In Databricks, local driver filesystem paths can be addressed with file:/ URI
    src_uri = f"file:{os.path.abspath(src_local_path)}" if os.path.exists(src_local_path) else f"file:{src_local_path}"
    
    print(f"Copying {filename} -> {dest_path}...")
    try:
        dbutils.fs.cp(src_uri, dest_path, recurse=False)
        successful_copies.append(filename)
        print(f"  ✓ Successfully copied: {filename}")
    except Exception as e:
        print(f"  ✗ Failed copying {filename}: {e}")
        failed_copies.append((filename, str(e)))

# COMMAND ----------

# Report summary
print("\n" + "=" * 60)
print(f"UPLOAD SUMMARY - Catalog: {catalog_name}")
print(f"Successful: {len(successful_copies)}/{len(files_to_copy)}")
if failed_copies:
    print(f"Failed: {len(failed_copies)}")
    for f, err in failed_copies:
        print(f"  - {f}: {err}")
    raise RuntimeError(f"Failed to copy {len(failed_copies)} file(s) to volume.")
else:
    print("All station data files uploaded successfully!")
print("=" * 60)
