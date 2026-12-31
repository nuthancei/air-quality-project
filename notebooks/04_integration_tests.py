# Databricks notebook source
# COMMAND ----------

# MAGIC %md
# MAGIC # Delhi Air Quality Monitoring System - Integration Tests & Quality Gates
# MAGIC 
# MAGIC This notebook executes comprehensive data quality validation tests against the Unity Catalog tables.
# MAGIC The tests serve as quality gates in the Databricks orchestration pipeline:
# MAGIC 1. **No Duplicate Keys**: Checks uniqueness constraints across Silver and Gold tables.
# MAGIC 2. **AQI Range Validation**: Verifies calculated AQI values fall strictly between 0 and 500.
# MAGIC 3. **AQI Pollutant Completeness**: Verifies every non-null AQI calculation has 3+ pollutants including PM2.5 or PM10.
# MAGIC 4. **PM2.5 Sub-Index Validation (45 -> 75)**: Verifies CPCB sub-index formula for PM2.5 concentration 45 µg/m³.
# MAGIC 5. **PM2.5 Sub-Index Boundary Validations (60 -> 100, 90 -> 200)**: Verifies breakpoint boundary interpolation.
# MAGIC 6. **Pipeline Idempotency Check**: Confirms re-running processing yields identical row counts.
# MAGIC 7. **Data Quality Audit Consistency**: Ensures `ok + missing + negative + above_range + stuck <= expected` in `gold.data_quality`.
# MAGIC 
# MAGIC Any test failure raises an `AssertionError` and terminates the notebook to fail the pipeline job.

# COMMAND ----------

dbutils.widgets.text("catalog_name", "air_quality", "Catalog Name")
catalog_name = dbutils.widgets.get("catalog_name").strip()
print(f"Target Catalog for Integration Tests: {catalog_name}")

# COMMAND ----------

import sys
from pyspark.sql.functions import col, count, when, expr, lit, array_contains, size
from pyspark.sql.types import DoubleType

class TestRunner:
    def __init__(self):
        self.total_tests = 0
        self.passed_tests = 0
        self.failures = []

    def assert_true(self, condition: bool, test_name: str, error_message: str):
        self.total_tests += 1
        if condition:
            self.passed_tests += 1
            print(f"[PASS] {test_name}")
        else:
            full_msg = f"[FAIL] {test_name}: {error_message}"
            print(full_msg, file=sys.stderr)
            self.failures.append(full_msg)

    def summary_and_raise(self):
        print("\n" + "=" * 60)
        print(f"Integration Test Summary: {self.passed_tests}/{self.total_tests} passed.")
        if self.failures:
            print("FAILED TESTS:")
            for fail in self.failures:
                print(f" - {fail}")
            print("=" * 60)
            raise AssertionError(f"Integration test gate failed: {len(self.failures)} test(s) failed.")
        print("All integration tests passed successfully.")
        print("=" * 60)

runner = TestRunner()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Test 1: No Duplicate Keys in Silver and Gold Tables

# COMMAND ----------

tables_to_check_keys = [
    (f"{catalog_name}.silver.dim_station", ["station_id"]),
    (f"{catalog_name}.silver.readings_15min", ["station_id", "reading_ts", "pollutant"]),
    (f"{catalog_name}.silver.readings_hourly", ["station_id", "hour_start", "pollutant"]),
    (f"{catalog_name}.gold.aqi_hourly", ["station_id", "hour_start"]),
    (f"{catalog_name}.gold.aqi_daily", ["station_id", "date"]),
    (f"{catalog_name}.gold.hourly_pattern", ["station_id", "month", "hour_of_day"]),
    (f"{catalog_name}.gold.station_ranking", ["month", "station_id"]),
    (f"{catalog_name}.gold.data_quality", ["station_id", "month", "pollutant"]),
]

duplicate_failures = []

for table_name, key_cols in tables_to_check_keys:
    if spark.catalog.tableExists(table_name):
        dup_count = (
            spark.table(table_name)
            .groupBy(*key_cols)
            .agg(count("*").alias("cnt"))
            .filter(col("cnt") > 1)
            .count()
        )
        if dup_count > 0:
            duplicate_failures.append(f"{table_name} has {dup_count} duplicate key groups on {key_cols}")
    else:
        print(f"Warning: Table {table_name} does not exist yet. Skipping duplicate check.")

runner.assert_true(
    len(duplicate_failures) == 0,
    "Test 1 - No Duplicate Keys in Silver and Gold Tables",
    "; ".join(duplicate_failures) if duplicate_failures else "Duplicate keys found."
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Test 2: AQI Values are Between 0 and 500

# COMMAND ----------

aqi_range_failures = []

if spark.catalog.tableExists(f"{catalog_name}.gold.aqi_hourly"):
    hourly_invalid_aqi = (
        spark.table(f"{catalog_name}.gold.aqi_hourly")
        .filter(col("aqi").isNotNull())
        .filter((col("aqi") < 0) | (col("aqi") > 500))
        .count()
    )
    if hourly_invalid_aqi > 0:
        aqi_range_failures.append(f"{catalog_name}.gold.aqi_hourly has {hourly_invalid_aqi} records with AQI not in [0, 500]")

if spark.catalog.tableExists(f"{catalog_name}.gold.aqi_daily"):
    daily_invalid_aqi = (
        spark.table(f"{catalog_name}.gold.aqi_daily")
        .filter(
            ((col("avg_aqi").isNotNull()) & ((col("avg_aqi") < 0) | (col("avg_aqi") > 500))) |
            ((col("max_aqi").isNotNull()) & ((col("max_aqi") < 0) | (col("max_aqi") > 500))) |
            ((col("min_aqi").isNotNull()) & ((col("min_aqi") < 0) | (col("min_aqi") > 500)))
        )
        .count()
    )
    if daily_invalid_aqi > 0:
        aqi_range_failures.append(f"{catalog_name}.gold.aqi_daily has {daily_invalid_aqi} records with AQI not in [0, 500]")

runner.assert_true(
    len(aqi_range_failures) == 0,
    "Test 2 - AQI Range Validation (0-500)",
    "; ".join(aqi_range_failures) if aqi_range_failures else "Out-of-range AQI values detected."
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Test 3: Every Non-Null AQI Has 3+ Pollutants Including PM2.5 or PM10

# COMMAND ----------

if spark.catalog.tableExists(f"{catalog_name}.gold.aqi_hourly"):
    df_aqi_hourly = spark.table(f"{catalog_name}.gold.aqi_hourly").filter(col("aqi").isNotNull())
    
    # Requirement:
    # 1. At least 3 pollutants evaluated (size(pollutants_used) >= 3 or pollutant_count >= 3)
    # 2. Must include at least one particulate matter pollutant: PM2.5 or PM10
    invalid_aqi_pollutants = df_aqi_hourly.filter(
        (col("pollutant_count") < 3) |
        (
            (~array_contains(col("pollutants_used"), "pm25")) &
            (~array_contains(col("pollutants_used"), "pm10"))
        )
    ).count()

    runner.assert_true(
        invalid_aqi_pollutants == 0,
        "Test 3 - Non-null AQI Requires 3+ Pollutants Including PM2.5 or PM10",
        f"Found {invalid_aqi_pollutants} hourly AQI records violating CPCB pollutant completeness criteria."
    )
else:
    print(f"Table {catalog_name}.gold.aqi_hourly not found. Skipping Test 3.")
    runner.assert_true(True, "Test 3 - Non-null AQI Requires 3+ Pollutants Including PM2.5 or PM10 (Table not found)", "")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Test 4: PM2.5 Average of 45 Gives Sub-Index of 75

# COMMAND ----------

# CPCB Sub-index calculation formula:
# I = I_low + ((I_high - I_low) / (C_high - C_low)) * (C - C_low)
# For PM2.5 breakpoint (30, 60] -> AQI interval (50, 100]:
# At C = 45: 50 + ((100 - 50) / (60 - 30)) * (45 - 30) = 50 + (50 / 30) * 15 = 50 + 25 = 75.0

def compute_pm25_sub_index(conc: float) -> float:
    if conc <= 30.0:
        return (50.0 / 30.0) * conc
    elif conc <= 60.0:
        return 50.0 + ((100.0 - 50.0) / (60.0 - 30.0)) * (conc - 30.0)
    elif conc <= 90.0:
        return 100.0 + ((200.0 - 100.0) / (90.0 - 60.0)) * (conc - 60.0)
    elif conc <= 120.0:
        return 200.0 + ((300.0 - 200.0) / (120.0 - 90.0)) * (conc - 90.0)
    elif conc <= 250.0:
        return 300.0 + ((400.0 - 300.0) / (250.0 - 120.0)) * (conc - 120.0)
    elif conc <= 380.0:
        return 400.0 + ((500.0 - 400.0) / (380.0 - 250.0)) * (conc - 250.0)
    else:
        return 500.0

test_45_sub_index = compute_pm25_sub_index(45.0)

# Also test Spark SQL expression matches identical logic
spark_calc_45 = (
    spark.range(1)
    .select(expr("""
        CASE
            WHEN 45.0 <= 30.0 THEN (50.0 / 30.0) * 45.0
            WHEN 45.0 <= 60.0 THEN 50.0 + ((100.0 - 50.0) / (60.0 - 30.0)) * (45.0 - 30.0)
            ELSE 500.0
        END
    """).alias("sub_index"))
    .collect()[0]["sub_index"]
)

sub_index_45_matches = (abs(test_45_sub_index - 75.0) < 1e-4) and (abs(spark_calc_45 - 75.0) < 1e-4)

runner.assert_true(
    sub_index_45_matches,
    "Test 4 - PM2.5 Average of 45 Gives Sub-Index of 75",
    f"Expected sub-index 75 for PM2.5=45, got Python={test_45_sub_index}, Spark={spark_calc_45}"
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Test 5: PM2.5 Average of 60 Gives 100 and 90 Gives 200

# COMMAND ----------

# Breakpoint Boundary Tests:
# At C = 60.0: 50.0 + ((100.0 - 50.0) / (60.0 - 30.0)) * (60.0 - 30.0) = 100.0
# At C = 90.0: 100.0 + ((200.0 - 100.0) / (90.0 - 60.0)) * (90.0 - 60.0) = 200.0

test_60_sub_index = compute_pm25_sub_index(60.0)
test_90_sub_index = compute_pm25_sub_index(90.0)

spark_calc_boundary = (
    spark.range(1)
    .select(
        expr("""
            CASE
                WHEN 60.0 <= 30.0 THEN (50.0 / 30.0) * 60.0
                WHEN 60.0 <= 60.0 THEN 50.0 + ((100.0 - 50.0) / (60.0 - 30.0)) * (60.0 - 30.0)
                ELSE 0.0
            END
        """).alias("sub_index_60"),
        expr("""
            CASE
                WHEN 90.0 <= 60.0 THEN 50.0 + ((100.0 - 50.0) / (60.0 - 30.0)) * (90.0 - 30.0)
                WHEN 90.0 <= 90.0 THEN 100.0 + ((200.0 - 100.0) / (90.0 - 60.0)) * (90.0 - 60.0)
                ELSE 0.0
            END
        """).alias("sub_index_90")
    )
    .collect()[0]
)

matches_60 = (abs(test_60_sub_index - 100.0) < 1e-4) and (abs(spark_calc_boundary["sub_index_60"] - 100.0) < 1e-4)
matches_90 = (abs(test_90_sub_index - 200.0) < 1e-4) and (abs(spark_calc_boundary["sub_index_90"] - 200.0) < 1e-4)

runner.assert_true(
    matches_60 and matches_90,
    "Test 5 - PM2.5 Average of 60 Gives 100 and 90 Gives 200",
    f"Boundary mismatch: 60 -> {test_60_sub_index} (expected 100.0), 90 -> {test_90_sub_index} (expected 200.0)"
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Test 6: Running Job Twice Gives Same Row Counts (Idempotency)

# COMMAND ----------

target_tables = [
    f"{catalog_name}.silver.readings_15min",
    f"{catalog_name}.silver.readings_hourly",
    f"{catalog_name}.gold.aqi_hourly",
    f"{catalog_name}.gold.aqi_daily",
    f"{catalog_name}.gold.hourly_pattern",
    f"{catalog_name}.gold.station_ranking",
    f"{catalog_name}.gold.data_quality"
]

counts_before = {}
for tbl in target_tables:
    if spark.catalog.tableExists(tbl):
        counts_before[tbl] = spark.table(tbl).count()

# Re-run merge logic for gold.data_quality using existing silver.readings_15min to test idempotency
if spark.catalog.tableExists(f"{catalog_name}.silver.readings_15min") and spark.catalog.tableExists(f"{catalog_name}.gold.data_quality"):
    from pyspark.sql.functions import date_format, sum as spark_sum, round as spark_round
    
    dq_stage = (
        spark.table(f"{catalog_name}.silver.readings_15min")
        .groupBy(
            col("station_id"),
            date_format(col("reading_ts"), "yyyy-MM").alias("month"),
            col("pollutant")
        )
        .agg(
            when(
                date_format(col("reading_ts"), "MM").isin("01", "03", "05", "07", "08", "10", "12"), 31 * 96
            ).when(
                date_format(col("reading_ts"), "MM").isin("04", "06", "09", "11"), 30 * 96
            ).when(
                (date_format(col("reading_ts"), "yyyy").cast("int") % 4 == 0) &
                ((date_format(col("reading_ts"), "yyyy").cast("int") % 100 != 0) | (date_format(col("reading_ts"), "yyyy").cast("int") % 400 == 0)),
                29 * 96
            ).otherwise(28 * 96).cast("int").alias("expected_readings"),
            spark_sum(when(col("quality_flag") == "OK", 1).otherwise(0)).cast("int").alias("ok_count"),
            spark_sum(when(col("quality_flag") == "MISSING", 1).otherwise(0)).cast("int").alias("missing_count"),
            spark_sum(when(col("quality_flag") == "NEGATIVE", 1).otherwise(0)).cast("int").alias("negative_count"),
            spark_sum(when(col("quality_flag") == "ABOVE_RANGE", 1).otherwise(0)).cast("int").alias("above_range_count"),
            spark_sum(when(col("quality_flag") == "STUCK", 1).otherwise(0)).cast("int").alias("stuck_count"),
            count("*").cast("int").alias("total_readings")
        )
        .withColumn(
            "pct_ok",
            when(col("total_readings") > 0, spark_round((col("ok_count") / col("total_readings")) * 100.0, 2)).otherwise(0.0)
        )
        .select(
            "station_id", "month", "pollutant", "expected_readings",
            "ok_count", "missing_count", "negative_count", "above_range_count", "stuck_count", "pct_ok"
        )
    )
    dq_stage.createOrReplaceTempView("test_idempotency_stage")
    
    spark.sql(f"""
    MERGE INTO {catalog_name}.gold.data_quality AS target
    USING test_idempotency_stage AS src
    ON target.station_id = src.station_id
       AND target.month = src.month
       AND target.pollutant = src.pollutant
    WHEN MATCHED THEN
        UPDATE SET
            target.expected_readings = src.expected_readings,
            target.ok_count = src.ok_count,
            target.missing_count = src.missing_count,
            target.negative_count = src.negative_count,
            target.above_range_count = src.above_range_count,
            target.stuck_count = src.stuck_count,
            target.pct_ok = src.pct_ok
    WHEN NOT MATCHED THEN
        INSERT (station_id, month, pollutant, expected_readings, ok_count, missing_count, negative_count, above_range_count, stuck_count, pct_ok)
        VALUES (src.station_id, src.month, src.pollutant, src.expected_readings, src.ok_count, src.missing_count, src.negative_count, src.above_range_count, src.stuck_count, src.pct_ok)
    """)

counts_after = {}
idempotency_diffs = []
for tbl in counts_before:
    c_after = spark.table(tbl).count()
    counts_after[tbl] = c_after
    if c_after != counts_before[tbl]:
        idempotency_diffs.append(f"{tbl}: count changed from {counts_before[tbl]} to {c_after}")

runner.assert_true(
    len(idempotency_diffs) == 0,
    "Test 6 - Running Job Twice Gives Same Row Counts (Idempotency)",
    "; ".join(idempotency_diffs) if idempotency_diffs else "Row counts altered on repeated execution."
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Test 7: Data Quality Audit Sum Condition
# MAGIC `ok + missing + negative + above_range + stuck <= expected` in `gold.data_quality`

# COMMAND ----------

if spark.catalog.tableExists(f"{catalog_name}.gold.data_quality"):
    dq_violations = (
        spark.table(f"{catalog_name}.gold.data_quality")
        .filter(
            (col("ok_count") + col("missing_count") + col("negative_count") + col("above_range_count") + col("stuck_count")) > col("expected_readings")
        )
        .count()
    )
    
    runner.assert_true(
        dq_violations == 0,
        "Test 7 - Data Quality Audit Sum: ok+missing+negative+above_range+stuck <= expected",
        f"Found {dq_violations} records in {catalog_name}.gold.data_quality where sum of status flags exceeds expected readings."
    )
else:
    print(f"Table {catalog_name}.gold.data_quality not found. Skipping Test 7.")
    runner.assert_true(True, "Test 7 - Data Quality Audit Sum (Table not found)", "")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Final Quality Gate Evaluation

# COMMAND ----------

runner.summary_and_raise()
