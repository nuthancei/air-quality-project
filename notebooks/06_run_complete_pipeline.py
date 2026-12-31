# Databricks notebook source
# COMMAND ----------

# MAGIC %md
# MAGIC # 06. Delhi Air Quality Monitoring System - Complete Pipeline Orchestrator
# MAGIC 
# MAGIC This notebook orchestrates the end-to-end execution of the Delhi Air Quality Monitoring pipeline:
# MAGIC 
# MAGIC 1. **Unity Catalog Setup**: `00_setup_unity_catalog` (initializes catalog, schemas, tables, and volumes)
# MAGIC 2. **Data Upload**: `00_upload_data_to_volumes` (copies CSV files to Unity Catalog landing volume)
# MAGIC 3. **Bronze Ingestion**: `01_bronze_ingestion` (Auto Loader raw streaming ingestion)
# MAGIC 4. **Silver Transformations**: `02_silver_transformations` (cleansing, quality flagging, hourly aggregates)
# MAGIC 5. **Gold Analytics & AQI**: `03_gold_aqi_calculation` (regulatory CPCB sub-index & AQI calculation)
# MAGIC 6. **Integration Tests**: `04_integration_tests` (validates 7 data quality gates and idempotency)
# MAGIC 7. **AI/BI Dashboard Creation**: `07_create_dashboard` (programmatically creates AI/BI Lakeview dashboard with 6 analytical views)
# MAGIC 
# MAGIC Features:
# MAGIC - Parameterized with `catalog_name` widget
# MAGIC - Progress tracking with elapsed execution time per stage
# MAGIC - Comprehensive error handling and exception trapping
# MAGIC - Tabular summary report of all executed stages with status and duration
# MAGIC - Explicit notebook exit signaling on success or failure

# COMMAND ----------

import time
import json
from datetime import datetime

# COMMAND ----------

# Parameterization Widget
dbutils.widgets.text("catalog_name", "air_quality", "Catalog Name")
dbutils.widgets.text("timeout_seconds_per_step", "1800", "Timeout Per Step (Seconds)")

catalog_name = dbutils.widgets.get("catalog_name").strip()
timeout_seconds_str = dbutils.widgets.get("timeout_seconds_per_step").strip()
timeout_seconds = int(timeout_seconds_str) if timeout_seconds_str.isdigit() else 1800

print(f"Target Catalog: {catalog_name}")
print(f"Step Timeout: {timeout_seconds}s")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Pipeline Stage Definitions

# COMMAND ----------

pipeline_stages = [
    {
        "step": 1,
        "name": "Setup Unity Catalog",
        "notebook": "00_setup_unity_catalog",
        "description": "Initialize catalog, schemas (bronze, silver, gold, ops) and managed volumes"
    },
    {
        "step": 2,
        "name": "Data Upload to Volumes",
        "notebook": "00_upload_data_to_volumes",
        "description": "Copy raw CAAQMS CSV files to /Volumes/<catalog>/bronze/landing_files/"
    },
    {
        "step": 3,
        "name": "Bronze Ingestion",
        "notebook": "01_bronze_ingestion",
        "description": "Ingest landing CSV files into bronze.readings_raw using Auto Loader"
    },
    {
        "step": 4,
        "name": "Silver Transformations",
        "notebook": "02_silver_transformations",
        "description": "Standardize 15-minute readings, quality flags, and hourly aggregation"
    },
    {
        "step": 5,
        "name": "Gold AQI Calculation",
        "notebook": "03_gold_aqi_calculation",
        "description": "Calculate regulatory CPCB AQI metrics, sub-indices, and analytics tables"
    },
    {
        "step": 6,
        "name": "Integration Tests",
        "notebook": "04_integration_tests",
        "description": "Execute 7 automated quality gates and idempotency tests"
    },
    {
        "step": 7,
        "name": "Create AI/BI Dashboard",
        "notebook": "07_create_dashboard",
        "description": "Programmatically create or update AI/BI Lakeview dashboard with 6 analytical views"
    }
]

# COMMAND ----------

# MAGIC %md
# MAGIC ### Orchestration Engine

# COMMAND ----------

def format_duration(seconds: float) -> str:
    """Format elapsed seconds into readable MM:SS format."""
    mins = int(seconds // 60)
    secs = int(seconds % 60)
    return f"{mins:02d}m {secs:02d}s"

results = []
overall_start_time = time.time()
pipeline_failed = False
failure_details = None

print("=" * 80)
print(f"STARTING COMPLETE PIPELINE EXECUTION FOR CATALOG: '{catalog_name}'")
print(f"Timestamp: {datetime.utcnow().strftime('%Y-%m-%d %H:%M:%S UTC')}")
print(f"Stages to execute: {len(pipeline_stages)}")
print("=" * 80)

for stage in pipeline_stages:
    step_num = stage["step"]
    stage_name = stage["name"]
    notebook_name = stage["notebook"]
    description = stage["description"]
    
    print(f"\n[{step_num}/{len(pipeline_stages)}] RUNNING STAGE: {stage_name} ({notebook_name})")
    print(f"Description: {description}")
    print("-" * 60)
    
    stage_start = time.time()
    stage_status = "RUNNING"
    error_message = None
    output_result = None
    
    try:
        # Run notebook with catalog_name parameter
        output_result = dbutils.notebook.run(
            notebook_name,
            timeout_seconds,
            {"catalog_name": catalog_name}
        )
        stage_duration = time.time() - stage_start
        stage_status = "SUCCESS"
        print(f"✓ [{stage_name}] COMPLETED in {format_duration(stage_duration)}")
        if output_result:
            print(f"  Notebook output: {output_result[:200]}..." if len(str(output_result)) > 200 else f"  Notebook output: {output_result}")
            
    except Exception as e:
        stage_duration = time.time() - stage_start
        stage_status = "FAILED"
        error_message = str(e)
        pipeline_failed = True
        failure_details = {
            "step": step_num,
            "stage": stage_name,
            "notebook": notebook_name,
            "error": error_message
        }
        print(f"✗ [{stage_name}] FAILED after {format_duration(stage_duration)}")
        print(f"  Error details: {error_message}")
        
    dashboard_url = None
    if stage_status == "SUCCESS" and notebook_name == "07_create_dashboard" and output_result:
        try:
            parsed_out = json.loads(output_result)
            dashboard_url = parsed_out.get("dashboard_url")
        except Exception:
            pass

    results.append({
        "step": step_num,
        "stage": stage_name,
        "notebook": notebook_name,
        "status": stage_status,
        "duration_seconds": round(stage_duration, 2),
        "duration_formatted": format_duration(stage_duration),
        "output": output_result,
        "dashboard_url": dashboard_url,
        "error": error_message
    })
    
    # Abort downstream stages if a critical upstream step fails
    if pipeline_failed:
        print(f"\nPipeline execution halted due to failure in stage {step_num}: {stage_name}")
        if step_num == 1:
            print("ERROR: Task 1 (Unity Catalog Setup) failed. Aborting pipeline; will not proceed to Task 2 (Data Upload).")
        break

    if step_num == 1:
        print("\nTask 1 completed successfully, proceeding to Task 2...")

# Mark skipped stages if failure occurred early
if pipeline_failed:
    executed_steps = {r["step"] for r in results}
    for stage in pipeline_stages:
        if stage["step"] not in executed_steps:
            results.append({
                "step": stage["step"],
                "stage": stage["name"],
                "notebook": stage["notebook"],
                "status": "SKIPPED",
                "duration_seconds": 0.0,
                "duration_formatted": "00m 00s",
                "error": "Skipped due to upstream failure"
            })

# COMMAND ----------

# MAGIC %md
# MAGIC ### Pipeline Execution Report

# COMMAND ----------

overall_duration = time.time() - overall_start_time

print("\n" + "=" * 80)
print(f"PIPELINE RUN REPORT: {catalog_name}")
print(f"Total Execution Time: {format_duration(overall_duration)}")
print(f"Overall Status: {'FAILED ✗' if pipeline_failed else 'SUCCESS ✓'}")
print("=" * 80)

# Format summary table
header = f"{'Step':<5} | {'Stage Name':<28} | {'Notebook':<28} | {'Status':<10} | {'Duration':<10}"
separator = "-" * len(header)
print(header)
print(separator)

for r in results:
    status_icon = "✓" if r["status"] == "SUCCESS" else ("✗" if r["status"] == "FAILED" else "-")
    status_display = f"{status_icon} {r['status']}"
    print(f"{r['step']:<5} | {r['stage'][:28]:<28} | {r['notebook'][:28]:<28} | {status_display:<10} | {r['duration_formatted']:<10}")

print(separator)

if pipeline_failed:
    print("\nFailure Summary:")
    print(f"  Failed Stage: {failure_details['stage']} (Notebook: {failure_details['notebook']})")
    print(f"  Error: {failure_details['error']}")
    print("\nAction required: Fix upstream stage error and re-run.")
    dbutils.notebook.exit(json.dumps({
        "status": "FAILED",
        "failed_stage": failure_details,
        "summary": results,
        "total_duration_seconds": round(overall_duration, 2)
    }))
else:
    print("\nAll pipeline stages, quality tests, and dashboard deployment completed successfully!")
    dashboard_info = next((r.get("dashboard_url") for r in results if r.get("notebook") == "07_create_dashboard" and r.get("dashboard_url")), None)
    if dashboard_info:
        print(f"Lakeview AI/BI Dashboard URL: {dashboard_info}")
    dbutils.notebook.exit(json.dumps({
        "status": "SUCCESS",
        "dashboard_url": dashboard_info,
        "summary": results,
        "total_duration_seconds": round(overall_duration, 2)
    }))
