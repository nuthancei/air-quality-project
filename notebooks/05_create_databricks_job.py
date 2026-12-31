# Databricks notebook source
# COMMAND ----------

# MAGIC %md
# MAGIC # Delhi Air Quality Monitoring Pipeline - Databricks Job Orchestration
# MAGIC 
# MAGIC This notebook creates or updates a multi-task Databricks Workflow Job via the Databricks Jobs REST API (2.1).
# MAGIC 
# MAGIC ### Pipeline Task Dependency Graph:
# MAGIC ```
# MAGIC [setup_air_quality_catalog]
# MAGIC             ↓
# MAGIC   [01_bronze_ingestion]
# MAGIC             ↓
# MAGIC [02_silver_transformations]
# MAGIC             ↓
# MAGIC  [03_gold_aqi_calculation]
# MAGIC             ↓
# MAGIC   [04_integration_tests]
# MAGIC ```
# MAGIC 
# MAGIC Features:
# MAGIC - Dynamic detection of Databricks host and API authentication token from notebook context / environment.
# MAGIC - `catalog_name` widget parameter propagated as `base_parameters` to all downstream notebook tasks.
# MAGIC - Idempotent job creation: inspects existing jobs, updates existing job definition if found, or creates a new job.
# MAGIC - Comprehensive error handling with HTTP status checks and diagnostics.

# COMMAND ----------

dbutils.widgets.text("catalog_name", "air_quality", "Catalog Name")
catalog_name = dbutils.widgets.get("catalog_name").strip()
print(f"Target Catalog for Orchestration Job: {catalog_name}")

# COMMAND ----------

import os
import json
import requests

def get_workspace_credentials():
    """
    Extracts Databricks workspace host URL and authentication token.
    Checks notebook runtime context first, then falls back to environment variables.
    """
    host = None
    token = None
    
    # Try retrieving from Databricks notebook context
    try:
        context = dbutils.notebook.entry_point.getDbutils().notebook().getContext()
        host = context.apiUrl().getOrElse(None)
        token = context.apiToken().getOrElse(None)
    except Exception as e:
        print(f"Context extraction notice: {e}")
        
    # Fallback to standard environment variables
    if not host:
        host = os.environ.get("DATABRICKS_HOST")
    if not token:
        token = os.environ.get("DATABRICKS_TOKEN")
        
    if host and host.endswith("/"):
        host = host[:-1]
        
    return host, token

def get_notebook_directory():
    """
    Determines the workspace folder path hosting this notebook so relative tasks resolve properly.
    """
    try:
        notebook_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().getOrElse(None)
        if notebook_path:
            return "/".join(notebook_path.split("/")[:-1])
    except Exception:
        pass
    return None

host, token = get_workspace_credentials()
notebook_dir = get_notebook_directory()

print(f"Databricks Host: {host if host else 'Not detected'}")
print(f"Token Configured: {'Yes' if token else 'No'}")
print(f"Notebook Directory: {notebook_dir if notebook_dir else 'Defaulting to workspace relative paths'}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Define Job Tasks & Configuration

# COMMAND ----------

job_name = f"delhi_air_quality_pipeline_{catalog_name}"

def build_notebook_path(task_name: str) -> str:
    """
    Builds the workspace path for a notebook task.
    """
    if notebook_dir:
        return f"{notebook_dir}/{task_name}"
    return task_name

# Define the 5 sequential tasks in execution order
tasks = [
    {
        "task_key": "setup_air_quality_catalog",
        "description": "Initialize Unity Catalog, schemas, and managed volumes",
        "notebook_task": {
            "notebook_path": build_notebook_path("setup_air_quality_catalog"),
            "base_parameters": {"catalog_name": catalog_name},
            "source": "WORKSPACE"
        },
        "depends_on": []
    },
    {
        "task_key": "01_bronze_ingestion",
        "description": "Auto Loader ingestion from landing volume into bronze.readings_raw",
        "notebook_task": {
            "notebook_path": build_notebook_path("01_bronze_ingestion"),
            "base_parameters": {"catalog_name": catalog_name},
            "source": "WORKSPACE"
        },
        "depends_on": [{"task_key": "setup_air_quality_catalog"}]
    },
    {
        "task_key": "02_silver_transformations",
        "description": "Standardize 15-minute readings, quality flags, and hourly aggregation",
        "notebook_task": {
            "notebook_path": build_notebook_path("02_silver_transformations"),
            "base_parameters": {"catalog_name": catalog_name},
            "source": "WORKSPACE"
        },
        "depends_on": [{"task_key": "01_bronze_ingestion"}]
    },
    {
        "task_key": "03_gold_aqi_calculation",
        "description": "Calculate regulatory CPCB AQI metrics, sub-indices, and analytics tables",
        "notebook_task": {
            "notebook_path": build_notebook_path("03_gold_aqi_calculation"),
            "base_parameters": {"catalog_name": catalog_name},
            "source": "WORKSPACE"
        },
        "depends_on": [{"task_key": "02_silver_transformations"}]
    },
    {
        "task_key": "04_integration_tests",
        "description": "Execute 7 data quality gates and idempotency checks",
        "notebook_task": {
            "notebook_path": build_notebook_path("04_integration_tests"),
            "base_parameters": {"catalog_name": catalog_name},
            "source": "WORKSPACE"
        },
        "depends_on": [{"task_key": "03_gold_aqi_calculation"}]
    }
]

job_settings = {
    "name": job_name,
    "description": f"Delhi Air Quality Monitoring System automated pipeline for catalog '{catalog_name}'",
    "tasks": tasks,
    "max_concurrent_runs": 1,
    "parameters": [
        {
            "name": "catalog_name",
            "default": catalog_name
        }
    ]
}

print("Job Configuration Payload:")
print(json.dumps(job_settings, indent=2))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Create or Update Databricks Job via Jobs API 2.1

# COMMAND ----------

def create_or_update_databricks_job(host: str, token: str, settings: dict):
    if not host or not token:
        print("[WARNING] Databricks host or API token is missing. Printing job JSON specification only.")
        return None

    headers = {
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/json"
    }

    try:
        # Step 1: Query existing jobs to check for existing job with same name
        list_url = f"{host}/api/2.1/jobs/list"
        response = requests.get(list_url, headers=headers, params={"expand_tasks": "false"}, timeout=30)
        response.raise_for_status()
        
        existing_jobs = response.json().get("jobs", [])
        existing_job_id = None
        for j in existing_jobs:
            if j.get("settings", {}).get("name") == settings["name"]:
                existing_job_id = j.get("job_id")
                break

        # Step 2: Create new or reset existing job
        if existing_job_id:
            print(f"Found existing Databricks Job '{settings['name']}' with ID: {existing_job_id}. Updating job definition...")
            reset_url = f"{host}/api/2.1/jobs/reset"
            reset_payload = {
                "job_id": existing_job_id,
                "new_settings": settings
            }
            reset_resp = requests.post(reset_url, headers=headers, json=reset_payload, timeout=30)
            reset_resp.raise_for_status()
            print(f"[SUCCESS] Updated Databricks Job ID: {existing_job_id}")
            print(f"Job URL: {host}/#job/{existing_job_id}")
            return existing_job_id
        else:
            print(f"Creating new Databricks Job '{settings['name']}'...")
            create_url = f"{host}/api/2.1/jobs/create"
            create_resp = requests.post(create_url, headers=headers, json=settings, timeout=30)
            create_resp.raise_for_status()
            new_job_id = create_resp.json().get("job_id")
            print(f"[SUCCESS] Created new Databricks Job with ID: {new_job_id}")
            print(f"Job URL: {host}/#job/{new_job_id}")
            return new_job_id

    except requests.exceptions.HTTPError as http_err:
        status_code = http_err.response.status_code if http_err.response is not None else "Unknown"
        error_detail = http_err.response.text if http_err.response is not None else str(http_err)
        print(f"[ERROR] HTTP Error {status_code} when calling Jobs API: {error_detail}", file=sys.stderr)
        raise RuntimeError(f"Databricks Jobs API failed with HTTP {status_code}: {error_detail}") from http_err
    except requests.exceptions.RequestException as req_err:
        print(f"[ERROR] Network error while connecting to Databricks Jobs API: {req_err}", file=sys.stderr)
        raise RuntimeError(f"Connection error to {host}: {req_err}") from req_err
    except Exception as e:
        print(f"[ERROR] Unexpected error in Databricks Jobs orchestration: {e}", file=sys.stderr)
        raise

# Execute Job Deployment
try:
    job_id = create_or_update_databricks_job(host, token, job_settings)
    if job_id:
        print(f"Pipeline Job successfully configured and ready to run (Job ID: {job_id}).")
    else:
        print("Completed in dry-run mode (host/token not available in current runtime environment).")
except Exception as err:
    print(f"Job orchestration setup encountered an error: {err}")
    raise
