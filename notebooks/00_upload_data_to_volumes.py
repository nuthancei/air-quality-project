# Databricks notebook source
# COMMAND ----------

# MAGIC %md
# MAGIC # 00. Upload Station Data to Landing Volume
# MAGIC 
# MAGIC This notebook discovers raw CAAQMS CSV files in Databricks Workspace Files
# MAGIC (`source_path` widget) and copies them to the Unity Catalog landing volume:
# MAGIC `/Volumes/<catalog_name>/bronze/landing_files/` using `dbutils.fs.cp`.

# COMMAND ----------

# Widgets for parameterization
default_source_path = "/Workspace/Users/[REDACTED_EMAIL]/.db_internal/genie/2b1a65e769b045bc8ab0a354a0ccfe8b/file_uploads/csv/"

dbutils.widgets.text("catalog_name", "air_quality", "Catalog Name")
dbutils.widgets.text("source_path", default_source_path, "Source Workspace Files Path")

catalog_name = dbutils.widgets.get("catalog_name").strip()
source_path = dbutils.widgets.get("source_path").strip()

# Ensure source_path ends with trailing slash if necessary for directory listing
if not source_path.endswith("/"):
    source_path = f"{source_path}/"

print(f"Target Catalog: {catalog_name}")
print(f"Source Workspace Files Path: {source_path}")

# COMMAND ----------

# Destination path in Unity Catalog managed volume
destination_volume_path = f"/Volumes/{catalog_name}/bronze/landing_files"
print(f"Target landing volume: {destination_volume_path}")

# Pre-check: Verify the target volume path exists using dbutils.fs.ls() before attempting any file copies
try:
    dbutils.fs.ls(destination_volume_path)
    print(f"✓ Verified target volume path exists and is accessible: {destination_volume_path}")
except Exception as e:
    print(f"ERROR: Volume path /Volumes/{catalog_name}/bronze/landing_files does not exist. Please run 00_setup_unity_catalog.py first.")
    raise RuntimeError(
        f"ERROR: Volume path /Volumes/{catalog_name}/bronze/landing_files does not exist. "
        "Please run 00_setup_unity_catalog.py first."
    ) from e

# COMMAND ----------

# List all CSV files in the source_path directory using dbutils.fs.ls()
print(f"Scanning for CSV files in: {source_path}")
try:
    dir_entries = dbutils.fs.ls(source_path)
    csv_files = [f for f in dir_entries if f.name.endswith(".csv") and not f.isDir()]
except Exception as e:
    print(f"Error accessing source path '{source_path}': {e}")
    raise e

print(f"Discovered {len(csv_files)} CSV file(s) in source directory:")
for f in csv_files:
    print(f"  - {f.name} ({f.size} bytes)")

# COMMAND ----------

# Copy each CSV file to the landing volume
successful_copies = []
failed_copies = []

for file_info in sorted(csv_files, key=lambda x: x.name):
    filename = file_info.name
    src_path = file_info.path
    dest_path = f"{destination_volume_path}/{filename}"

    print(f"Copying {filename} from Workspace Files to Volumes...")
    try:
        dbutils.fs.cp(src_path, dest_path, overwrite=True)
        successful_copies.append(filename)
        print(f"  ✓ Successfully copied: {filename} -> {dest_path}")
    except Exception as e:
        print(f"  ✗ Failed copying {filename}: {e}")
        failed_copies.append((filename, str(e)))

# COMMAND ----------

# Print summary
print("\n" + "=" * 60)
print(f"UPLOAD SUMMARY - Catalog: {catalog_name}")
print(f"Total files found: {len(csv_files)}")
print(f"Successfully copied: {len(successful_copies)}")
print(f"Failures: {len(failed_copies)}")

if failed_copies:
    print("\nFailed files:")
    for f, err in failed_copies:
        print(f"  - {f}: {err}")
    raise RuntimeError(f"Failed to copy {len(failed_copies)} file(s) to volume.")
else:
    print("All discovered station CSV files copied successfully!")
print("=" * 60)
