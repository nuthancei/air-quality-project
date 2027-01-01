# Databricks notebook source
# COMMAND ----------

# MAGIC %md
# MAGIC # 00. Upload Station Data to Landing Volume
# MAGIC 
# MAGIC This notebook discovers raw CAAQMS CSV files in Databricks Workspace Files
# MAGIC (`source_path` widget or auto-detected locations) and copies them to the Unity Catalog landing volume:
# MAGIC `/Volumes/<catalog_name>/bronze/landing_files/` using `dbutils.fs.cp`.

# COMMAND ----------

# Widgets for parameterization
dbutils.widgets.text("catalog_name", "air_quality", "Catalog Name")
dbutils.widgets.text("source_path", "", "Source Workspace Files Path")

catalog_name = dbutils.widgets.get("catalog_name").strip()
source_path = dbutils.widgets.get("source_path").strip()

print(f"Target Catalog: {catalog_name}")

# Auto-detect source path if not explicitly provided
if not source_path:
    print("No source_path widget provided. Auto-detecting source path for CSV files...")
    detected_path = None
    attempted_paths = []

    # Location 1 (FIRST): Check Git repository data/ folder
    try:
        notebook_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
        if "/notebooks/" in notebook_path:
            repo_root = notebook_path.split("/notebooks/")[0]
        elif notebook_path.endswith("/notebooks"):
            repo_root = notebook_path[:-len("/notebooks")]
        else:
            repo_root = "/".join(notebook_path.rstrip("/").split("/")[:-1])
        
        repo_data_path = f"{repo_root}/data"
        if not repo_data_path.endswith("/"):
            repo_data_path = f"{repo_data_path}/"
        
        attempted_paths.append(repo_data_path)
        print(f"Checking for CSV files in Git repository: {repo_root}/data/")

        try:
            entries = dbutils.fs.ls(repo_data_path)
            csvs = [f for f in entries if f.name.endswith(".csv") and not f.isDir()]
            if csvs:
                print("✓ Found CSV files in Git repository data/ folder")
                detected_path = repo_data_path
            else:
                print(f"No CSV files found in: {repo_data_path}")
        except Exception as e:
            print(f"Not accessible: {repo_data_path} - {e}")
    except Exception as e:
        print(f"Could not determine Git repository path: {e}")

    # Locations 2, 3, 4: Workspace Files locations (if not found in Git repository)
    if not detected_path:
        current_user = spark.sql("SELECT current_user()").collect()[0][0]
        print(f"Current user: {current_user}")

        # Build candidate Workspace locations
        candidate_locations = []

        # Location 2: Check for genie conversation folders under .db_internal/genie/
        genie_base = f"/Workspace/Users/{current_user}/.db_internal/genie"
        try:
            genie_entries = dbutils.fs.ls(genie_base)
            for entry in genie_entries:
                conv_id = entry.name.rstrip("/")
                candidate_locations.append(f"/Workspace/Users/{current_user}/.db_internal/genie/{conv_id}/file_uploads/csv/")
        except Exception as e:
            pass

        # Location 3: Check user file uploads
        candidate_locations.append(f"/Workspace/Users/{current_user}/file_uploads/csv/")
        # Location 4: Finally check Shared file uploads
        candidate_locations.append("/Workspace/Shared/file_uploads/csv/")

        # Remove duplicates while preserving order
        deduped_candidates = []
        for loc in candidate_locations:
            if loc not in deduped_candidates:
                deduped_candidates.append(loc)

        for path in deduped_candidates:
            if not path.endswith("/"):
                path = f"{path}/"
            attempted_paths.append(path)
            print(f"Checking for CSV files in: {path}")

            try:
                entries = dbutils.fs.ls(path)
                csvs = [f for f in entries if f.name.endswith(".csv") and not f.isDir()]
                if csvs:
                    print(f"✓ Found CSV files in: {path}")
                    detected_path = path
                    break
                else:
                    print(f"No CSV files found in: {path}")
            except Exception as e:
                print(f"Not accessible: {path} - {e}")

    if not detected_path:
        error_msg = (
            "ERROR: Could not auto-detect a valid source directory containing CSV files.\n"
            "Attempted locations:\n"
            + "\n".join(f"  - {p}" for p in attempted_paths)
            + "\nPlease provide the 'source_path' widget with the directory containing your station CSV files."
        )
        print(error_msg)
        raise RuntimeError(error_msg)

    source_path = detected_path
else:
    # Ensure explicit source_path ends with trailing slash
    if not source_path.endswith("/"):
        source_path = f"{source_path}/"
    print(f"Using explicitly specified source path: {source_path}")

print(f"Selected Source Workspace Files Path: {source_path}")

# COMMAND ----------

# Destination path in Unity Catalog managed volume
destination_volume_path = f"/Volumes/{catalog_name}/bronze/landing_files"
print(f"Verifying volume path: {destination_volume_path}")

# Pre-check: Verify the target volume path exists using dbutils.fs.ls() before attempting any file copies
try:
    dbutils.fs.ls(destination_volume_path)
    print(f"✓ Verified target volume path exists and is accessible: {destination_volume_path}")
except Exception as e:
    print(f"ERROR: Failed to access volume path '{destination_volume_path}': {e}")
    print("Suggestion: Make sure Unity Catalog setup completed successfully and you have permissions to access the volume.")
    raise RuntimeError(
        f"ERROR: Volume path '{destination_volume_path}' is not accessible: {e}. "
        "Make sure Unity Catalog setup completed successfully and you have permissions to access the volume."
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
        error_type = type(e).__name__
        error_msg = str(e)
        print(f"  ✗ Failed copying {filename} [{error_type}]: {error_msg}")
        failed_copies.append((filename, f"{error_type}: {error_msg}"))

# COMMAND ----------

# Print summary
print("\n" + "=" * 60)
print(f"UPLOAD SUMMARY - Catalog: {catalog_name}")
print(f"Source path used: {source_path}")
print(f"Target volume path: {destination_volume_path}")
print(f"Files found: {len(csv_files)}")
print(f"Files successfully copied: {len(successful_copies)}")
print(f"Files failed: {len(failed_copies)}")

if failed_copies:
    print("\nFailed files details:")
    for f, err in failed_copies:
        print(f"  - {f}: {err}")
    raise RuntimeError(f"Failed to copy {len(failed_copies)} file(s) to volume.")
else:
    print("All discovered station CSV files copied successfully!")
print("=" * 60)
