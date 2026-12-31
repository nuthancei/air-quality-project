# Databricks notebook source
# COMMAND ----------

# MAGIC %md
# MAGIC # Delhi Air Quality Monitoring System - Gold Layer AQI Calculation
# MAGIC 
# MAGIC This notebook implements the Gold layer analytics and reporting tables:
# MAGIC 1. `gold.aqi_breakpoints`: CPCB AQI reference breakpoints across 6 categories × 8 pollutants.
# MAGIC 2. `gold.aqi_hourly`: Hourly AQI calculated using rolling averages (24h for PM2.5, PM10, NO2, SO2, NH3; 8h for O3, CO), linear sub-index interpolation, dominant pollutant, and CPCB validity criteria (>= 3 pollutants including PM2.5 or PM10).
# MAGIC 3. `gold.aqi_daily`: Daily maximum AQI per station per day.
# MAGIC 4. `gold.hourly_pattern`: Diurnal pollutant averages (PM2.5, PM10) grouped by station, month, and hour of day.
# MAGIC 5. `gold.station_ranking`: Monthly station air quality rankings by average AQI and days with poor-or-worse air quality (threshold: >= 20 AQI days).
# MAGIC 6. `gold.data_quality`: Monthly sensor quality audit (expected, ok, missing, negative, above-range, stuck counts, and pct_ok).

# COMMAND ----------

dbutils.widgets.text("catalog_name", "air_quality", "Catalog Name")
catalog_name = dbutils.widgets.get("catalog_name").strip()
print(f"Target Catalog: {catalog_name}")

# COMMAND ----------

from pyspark.sql.functions import (
    col,
    when,
    lit,
    avg,
    round as spark_round,
    count,
    sum as spark_sum,
    max as spark_max,
    min as spark_min,
    to_date,
    date_format,
    month,
    hour,
    array,
    array_compact,
    coalesce,
    greatest,
    row_number,
    dense_rank
)
from pyspark.sql.window import Window
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    DoubleType
)

# Ensure Gold schema exists
spark.sql(f"""
CREATE SCHEMA IF NOT EXISTS {catalog_name}.gold
COMMENT 'Curated AQI metrics'
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Breakpoints Table (`gold.aqi_breakpoints`)

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {catalog_name}.gold.aqi_breakpoints (
    category STRING COMMENT 'CPCB AQI Category Name',
    category_order INT COMMENT 'Category severity order (1=Good to 6=Severe)',
    aqi_min INT COMMENT 'Lower AQI bound for category',
    aqi_max INT COMMENT 'Upper AQI bound for category',
    pollutant STRING COMMENT 'Standard pollutant identifier or AQI index',
    c_min DOUBLE COMMENT 'Lower concentration / index bound',
    c_max DOUBLE COMMENT 'Upper concentration / index bound',
    unit STRING COMMENT 'Measurement unit',
    averaging_window_hours INT COMMENT 'Averaging window duration in hours'
)
USING DELTA
COMMENT 'CPCB AQI breakpoints for 6 categories across 8 pollutants'
""")

breakpoints_data = [
    # Category 1: Good (0 - 50)
    ("Good", 1, 0, 50, "pm25", 0.0, 30.0, "µg/m³", 24),
    ("Good", 1, 0, 50, "pm10", 0.0, 50.0, "µg/m³", 24),
    ("Good", 1, 0, 50, "no2", 0.0, 40.0, "µg/m³", 24),
    ("Good", 1, 0, 50, "so2", 0.0, 40.0, "µg/m³", 24),
    ("Good", 1, 0, 50, "co", 0.0, 1.0, "mg/m³", 8),
    ("Good", 1, 0, 50, "o3", 0.0, 50.0, "µg/m³", 8),
    ("Good", 1, 0, 50, "nh3", 0.0, 200.0, "µg/m³", 24),
    ("Good", 1, 0, 50, "aqi", 0.0, 50.0, "index", 24),

    # Category 2: Satisfactory (51 - 100)
    ("Satisfactory", 2, 51, 100, "pm25", 30.0, 60.0, "µg/m³", 24),
    ("Satisfactory", 2, 51, 100, "pm10", 50.0, 100.0, "µg/m³", 24),
    ("Satisfactory", 2, 51, 100, "no2", 40.0, 80.0, "µg/m³", 24),
    ("Satisfactory", 2, 51, 100, "so2", 40.0, 80.0, "µg/m³", 24),
    ("Satisfactory", 2, 51, 100, "co", 1.0, 2.0, "mg/m³", 8),
    ("Satisfactory", 2, 51, 100, "o3", 50.0, 100.0, "µg/m³", 8),
    ("Satisfactory", 2, 51, 100, "nh3", 200.0, 400.0, "µg/m³", 24),
    ("Satisfactory", 2, 51, 100, "aqi", 51.0, 100.0, "index", 24),

    # Category 3: Moderate (101 - 200)
    ("Moderate", 3, 101, 200, "pm25", 60.0, 90.0, "µg/m³", 24),
    ("Moderate", 3, 101, 200, "pm10", 100.0, 250.0, "µg/m³", 24),
    ("Moderate", 3, 101, 200, "no2", 80.0, 180.0, "µg/m³", 24),
    ("Moderate", 3, 101, 200, "so2", 80.0, 380.0, "µg/m³", 24),
    ("Moderate", 3, 101, 200, "co", 2.0, 10.0, "mg/m³", 8),
    ("Moderate", 3, 101, 200, "o3", 100.0, 168.0, "µg/m³", 8),
    ("Moderate", 3, 101, 200, "nh3", 400.0, 800.0, "µg/m³", 24),
    ("Moderate", 3, 101, 200, "aqi", 101.0, 200.0, "index", 24),

    # Category 4: Poor (201 - 300)
    ("Poor", 4, 201, 300, "pm25", 90.0, 120.0, "µg/m³", 24),
    ("Poor", 4, 201, 300, "pm10", 250.0, 350.0, "µg/m³", 24),
    ("Poor", 4, 201, 300, "no2", 180.0, 280.0, "µg/m³", 24),
    ("Poor", 4, 201, 300, "so2", 380.0, 800.0, "µg/m³", 24),
    ("Poor", 4, 201, 300, "co", 10.0, 17.0, "mg/m³", 8),
    ("Poor", 4, 201, 300, "o3", 168.0, 208.0, "µg/m³", 8),
    ("Poor", 4, 201, 300, "nh3", 800.0, 1200.0, "µg/m³", 24),
    ("Poor", 4, 201, 300, "aqi", 201.0, 300.0, "index", 24),

    # Category 5: Very Poor (301 - 400)
    ("Very Poor", 5, 301, 400, "pm25", 120.0, 250.0, "µg/m³", 24),
    ("Very Poor", 5, 301, 400, "pm10", 350.0, 430.0, "µg/m³", 24),
    ("Very Poor", 5, 301, 400, "no2", 280.0, 400.0, "µg/m³", 24),
    ("Very Poor", 5, 301, 400, "so2", 800.0, 1600.0, "µg/m³", 24),
    ("Very Poor", 5, 301, 400, "co", 17.0, 34.0, "mg/m³", 8),
    ("Very Poor", 5, 301, 400, "o3", 208.0, 748.0, "µg/m³", 8),
    ("Very Poor", 5, 301, 400, "nh3", 1200.0, 1800.0, "µg/m³", 24),
    ("Very Poor", 5, 301, 400, "aqi", 301.0, 400.0, "index", 24),

    # Category 6: Severe (401 - 500)
    ("Severe", 6, 401, 500, "pm25", 250.0, 380.0, "µg/m³", 24),
    ("Severe", 6, 401, 500, "pm10", 430.0, 500.0, "µg/m³", 24),
    ("Severe", 6, 401, 500, "no2", 400.0, 500.0, "µg/m³", 24),
    ("Severe", 6, 401, 500, "so2", 1600.0, 2000.0, "µg/m³", 24),
    ("Severe", 6, 401, 500, "co", 34.0, 50.0, "mg/m³", 8),
    ("Severe", 6, 401, 500, "o3", 748.0, 1000.0, "µg/m³", 8),
    ("Severe", 6, 401, 500, "nh3", 1800.0, 2400.0, "µg/m³", 24),
    ("Severe", 6, 401, 500, "aqi", 401.0, 500.0, "index", 24),
]

breakpoints_schema = StructType([
    StructField("category", StringType(), False),
    StructField("category_order", IntegerType(), False),
    StructField("aqi_min", IntegerType(), False),
    StructField("aqi_max", IntegerType(), False),
    StructField("pollutant", StringType(), False),
    StructField("c_min", DoubleType(), False),
    StructField("c_max", DoubleType(), False),
    StructField("unit", StringType(), False),
    StructField("averaging_window_hours", IntegerType(), False),
])

breakpoints_df = spark.createDataFrame(breakpoints_data, schema=breakpoints_schema)
breakpoints_df.createOrReplaceTempView("gold_aqi_breakpoints_stage")

spark.sql(f"""
MERGE INTO {catalog_name}.gold.aqi_breakpoints AS target
USING gold_aqi_breakpoints_stage AS src
ON target.category = src.category
   AND target.pollutant = src.pollutant
WHEN MATCHED THEN
    UPDATE SET
        target.category_order = src.category_order,
        target.aqi_min = src.aqi_min,
        target.aqi_max = src.aqi_max,
        target.c_min = src.c_min,
        target.c_max = src.c_max,
        target.unit = src.unit,
        target.averaging_window_hours = src.averaging_window_hours
WHEN NOT MATCHED THEN
    INSERT (
        category,
        category_order,
        aqi_min,
        aqi_max,
        pollutant,
        c_min,
        c_max,
        unit,
        averaging_window_hours
    )
    VALUES (
        src.category,
        src.category_order,
        src.aqi_min,
        src.aqi_max,
        src.pollutant,
        src.c_min,
        src.c_max,
        src.unit,
        src.averaging_window_hours
    )
""")

print(f"Table '{catalog_name}.gold.aqi_breakpoints' verified and populated ({len(breakpoints_data)} records).")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Hourly AQI Table (`gold.aqi_hourly`)

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {catalog_name}.gold.aqi_hourly (
    station_id STRING COMMENT 'Station unique code',
    hour_start TIMESTAMP_NTZ COMMENT 'Start timestamp of observation hour',
    aqi INT COMMENT 'Combined CPCB AQI rounded to whole number',
    aqi_category STRING COMMENT 'CPCB AQI Category (Good, Satisfactory, Moderate, Poor, Very Poor, Severe)',
    dominant_pollutant STRING COMMENT 'Pollutant contributing the highest sub-index',
    pollutants_used ARRAY<STRING> COMMENT 'List of valid pollutants included in AQI computation',
    sub_index_pm25 DOUBLE COMMENT 'Calculated sub-index for PM2.5',
    sub_index_pm10 DOUBLE COMMENT 'Calculated sub-index for PM10',
    sub_index_no2 DOUBLE COMMENT 'Calculated sub-index for NO2',
    sub_index_so2 DOUBLE COMMENT 'Calculated sub-index for SO2',
    sub_index_co DOUBLE COMMENT 'Calculated sub-index for CO',
    sub_index_o3 DOUBLE COMMENT 'Calculated sub-index for O3',
    sub_index_nh3 DOUBLE COMMENT 'Calculated sub-index for NH3'
)
USING DELTA
PARTITIONED BY (date_partition)
COMMENT 'Curated hourly AQI with rolling averages and sub-indices'
""")

silver_hourly_exists = spark.catalog.tableExists(f"{catalog_name}.silver.readings_hourly")

if silver_hourly_exists:
    # 1. Base valid hourly observations
    silver_hourly_df = (
        spark.table(f"{catalog_name}.silver.readings_hourly")
        .filter((col("quality_flag") == "OK") & col("avg_value").isNotNull() & (col("avg_value") >= 0))
        .select(
            col("station_id"),
            col("hour_start"),
            col("pollutant"),
            col("avg_value"),
            (col("hour_start").cast("bigint")).alias("ts_sec")
        )
    )

    # 2. Rolling window definitions (in seconds)
    # 24-hour window: current hour and past 23 hours (23 * 3600 seconds prior)
    # 8-hour window: current hour and past 7 hours (7 * 3600 seconds prior)
    w_24h = (
        Window.partitionBy("station_id", "pollutant")
        .orderBy("ts_sec")
        .rangeBetween(-23 * 3600, 0)
    )
    w_8h = (
        Window.partitionBy("station_id", "pollutant")
        .orderBy("ts_sec")
        .rangeBetween(-7 * 3600, 0)
    )

    rolling_df = (
        silver_hourly_df
        .withColumn(
            "roll_avg_24h",
            avg("avg_value").over(w_24h)
        )
        .withColumn(
            "roll_cnt_24h",
            count("avg_value").over(w_24h)
        )
        .withColumn(
            "roll_avg_8h",
            avg("avg_value").over(w_8h)
        )
        .withColumn(
            "roll_cnt_8h",
            count("avg_value").over(w_8h)
        )
        .withColumn(
            "concentration",
            when(
                col("pollutant").isin("pm25", "pm10", "no2", "so2", "nh3"),
                when(col("roll_cnt_24h") >= 16, col("roll_avg_24h")).otherwise(None)
            ).when(
                col("pollutant").isin("co", "o3"),
                when(col("roll_cnt_8h") >= 6, col("roll_avg_8h")).otherwise(None)
            ).otherwise(None)
        )
        .filter(col("concentration").isNotNull())
        .select("station_id", "hour_start", "pollutant", "concentration")
    )

    # 3. Sub-index calculation via linear interpolation treating bands continuously
    # Formula: Ip = I_lo + (I_hi - I_lo) / (B_hi - B_lo) * (C - B_lo)
    sub_index_expr = (
        when(
            col("pollutant") == "pm25",
            when(col("concentration") <= 30.0, col("concentration") * (50.0 / 30.0))
            .when(col("concentration") <= 60.0, 50.0 + (col("concentration") - 30.0) * (50.0 / 30.0))
            .when(col("concentration") <= 90.0, 100.0 + (col("concentration") - 60.0) * (100.0 / 30.0))
            .when(col("concentration") <= 120.0, 200.0 + (col("concentration") - 90.0) * (100.0 / 30.0))
            .when(col("concentration") <= 250.0, 300.0 + (col("concentration") - 120.0) * (100.0 / 130.0))
            .otherwise(400.0 + (col("concentration") - 250.0) * (100.0 / 130.0))
        )
        .when(
            col("pollutant") == "pm10",
            when(col("concentration") <= 50.0, col("concentration") * (50.0 / 50.0))
            .when(col("concentration") <= 100.0, 50.0 + (col("concentration") - 50.0) * (50.0 / 50.0))
            .when(col("concentration") <= 250.0, 100.0 + (col("concentration") - 100.0) * (100.0 / 150.0))
            .when(col("concentration") <= 350.0, 200.0 + (col("concentration") - 250.0) * (100.0 / 100.0))
            .when(col("concentration") <= 430.0, 300.0 + (col("concentration") - 350.0) * (100.0 / 80.0))
            .otherwise(400.0 + (col("concentration") - 430.0) * (100.0 / 70.0))
        )
        .when(
            col("pollutant") == "no2",
            when(col("concentration") <= 40.0, col("concentration") * (50.0 / 40.0))
            .when(col("concentration") <= 80.0, 50.0 + (col("concentration") - 40.0) * (50.0 / 40.0))
            .when(col("concentration") <= 180.0, 100.0 + (col("concentration") - 80.0) * (100.0 / 100.0))
            .when(col("concentration") <= 280.0, 200.0 + (col("concentration") - 180.0) * (100.0 / 100.0))
            .when(col("concentration") <= 400.0, 300.0 + (col("concentration") - 280.0) * (100.0 / 120.0))
            .otherwise(400.0 + (col("concentration") - 400.0) * (100.0 / 100.0))
        )
        .when(
            col("pollutant") == "so2",
            when(col("concentration") <= 40.0, col("concentration") * (50.0 / 40.0))
            .when(col("concentration") <= 80.0, 50.0 + (col("concentration") - 40.0) * (50.0 / 40.0))
            .when(col("concentration") <= 380.0, 100.0 + (col("concentration") - 80.0) * (100.0 / 300.0))
            .when(col("concentration") <= 800.0, 200.0 + (col("concentration") - 380.0) * (100.0 / 420.0))
            .when(col("concentration") <= 1600.0, 300.0 + (col("concentration") - 800.0) * (100.0 / 800.0))
            .otherwise(400.0 + (col("concentration") - 1600.0) * (100.0 / 400.0))
        )
        .when(
            col("pollutant") == "co",
            when(col("concentration") <= 1.0, col("concentration") * (50.0 / 1.0))
            .when(col("concentration") <= 2.0, 50.0 + (col("concentration") - 1.0) * (50.0 / 1.0))
            .when(col("concentration") <= 10.0, 100.0 + (col("concentration") - 2.0) * (100.0 / 8.0))
            .when(col("concentration") <= 17.0, 200.0 + (col("concentration") - 10.0) * (100.0 / 7.0))
            .when(col("concentration") <= 34.0, 300.0 + (col("concentration") - 17.0) * (100.0 / 17.0))
            .otherwise(400.0 + (col("concentration") - 34.0) * (100.0 / 16.0))
        )
        .when(
            col("pollutant") == "o3",
            when(col("concentration") <= 50.0, col("concentration") * (50.0 / 50.0))
            .when(col("concentration") <= 100.0, 50.0 + (col("concentration") - 50.0) * (50.0 / 50.0))
            .when(col("concentration") <= 168.0, 100.0 + (col("concentration") - 100.0) * (100.0 / 68.0))
            .when(col("concentration") <= 208.0, 200.0 + (col("concentration") - 168.0) * (100.0 / 40.0))
            .when(col("concentration") <= 748.0, 300.0 + (col("concentration") - 208.0) * (100.0 / 540.0))
            .otherwise(400.0 + (col("concentration") - 748.0) * (100.0 / 252.0))
        )
        .when(
            col("pollutant") == "nh3",
            when(col("concentration") <= 200.0, col("concentration") * (50.0 / 200.0))
            .when(col("concentration") <= 400.0, 50.0 + (col("concentration") - 200.0) * (50.0 / 200.0))
            .when(col("concentration") <= 800.0, 100.0 + (col("concentration") - 400.0) * (100.0 / 400.0))
            .when(col("concentration") <= 1200.0, 200.0 + (col("concentration") - 800.0) * (100.0 / 400.0))
            .when(col("concentration") <= 1800.0, 300.0 + (col("concentration") - 1200.0) * (100.0 / 600.0))
            .otherwise(400.0 + (col("concentration") - 1800.0) * (100.0 / 600.0))
        )
    )

    sub_index_df = rolling_df.withColumn("sub_index", sub_index_expr)

    # 4. Pivot sub-indices by pollutant
    pivoted_df = (
        sub_index_df
        .groupBy("station_id", "hour_start")
        .pivot("pollutant", ["pm25", "pm10", "no2", "so2", "co", "o3", "nh3"])
        .agg(spark_max("sub_index"))
        .withColumnRenamed("pm25", "sub_index_pm25")
        .withColumnRenamed("pm10", "sub_index_pm10")
        .withColumnRenamed("no2", "sub_index_no2")
        .withColumnRenamed("so2", "sub_index_so2")
        .withColumnRenamed("co", "sub_index_co")
        .withColumnRenamed("o3", "sub_index_o3")
        .withColumnRenamed("nh3", "sub_index_nh3")
    )

    # 5. Build pollutants_used array and check CPCB validity constraints
    pivoted_with_arrays = (
        pivoted_df
        .withColumn(
            "pollutants_used",
            array_compact(array(
                when(col("sub_index_pm25").isNotNull(), lit("pm25")),
                when(col("sub_index_pm10").isNotNull(), lit("pm10")),
                when(col("sub_index_no2").isNotNull(), lit("no2")),
                when(col("sub_index_so2").isNotNull(), lit("so2")),
                when(col("sub_index_co").isNotNull(), lit("co")),
                when(col("sub_index_o3").isNotNull(), lit("o3")),
                when(col("sub_index_nh3").isNotNull(), lit("nh3"))
            ))
        )
        .withColumn(
            "pollutant_count",
            (
                when(col("sub_index_pm25").isNotNull(), 1).otherwise(0) +
                when(col("sub_index_pm10").isNotNull(), 1).otherwise(0) +
                when(col("sub_index_no2").isNotNull(), 1).otherwise(0) +
                when(col("sub_index_so2").isNotNull(), 1).otherwise(0) +
                when(col("sub_index_co").isNotNull(), 1).otherwise(0) +
                when(col("sub_index_o3").isNotNull(), 1).otherwise(0) +
                when(col("sub_index_nh3").isNotNull(), 1).otherwise(0)
            )
        )
        .withColumn(
            "has_particulate",
            col("sub_index_pm25").isNotNull() | col("sub_index_pm10").isNotNull()
        )
        # CPCB rule: At least 3 pollutants, including PM2.5 or PM10
        .filter((col("pollutant_count") >= 3) & col("has_particulate"))
    )

    # 6. Determine raw maximum sub-index, dominant pollutant, and final whole-number AQI
    max_sub_index_expr = greatest(
        coalesce(col("sub_index_pm25"), lit(-1.0)),
        coalesce(col("sub_index_pm10"), lit(-1.0)),
        coalesce(col("sub_index_no2"), lit(-1.0)),
        coalesce(col("sub_index_so2"), lit(-1.0)),
        coalesce(col("sub_index_co"), lit(-1.0)),
        coalesce(col("sub_index_o3"), lit(-1.0)),
        coalesce(col("sub_index_nh3"), lit(-1.0))
    )

    dominant_expr = (
        when(col("sub_index_pm25") == col("raw_max_sub_index"), lit("pm25"))
        .when(col("sub_index_pm10") == col("raw_max_sub_index"), lit("pm10"))
        .when(col("sub_index_no2") == col("raw_max_sub_index"), lit("no2"))
        .when(col("sub_index_so2") == col("raw_max_sub_index"), lit("so2"))
        .when(col("sub_index_co") == col("raw_max_sub_index"), lit("co"))
        .when(col("sub_index_o3") == col("raw_max_sub_index"), lit("o3"))
        .when(col("sub_index_nh3") == col("raw_max_sub_index"), lit("nh3"))
        .otherwise(None)
    )

    aqi_hourly_final = (
        pivoted_with_arrays
        .withColumn("raw_max_sub_index", max_sub_index_expr)
        .withColumn("aqi", spark_round(col("raw_max_sub_index")).cast("int"))
        .withColumn("dominant_pollutant", dominant_expr)
        .withColumn(
            "aqi_category",
            when(col("aqi") <= 50, "Good")
            .when(col("aqi") <= 100, "Satisfactory")
            .when(col("aqi") <= 200, "Moderate")
            .when(col("aqi") <= 300, "Poor")
            .when(col("aqi") <= 400, "Very Poor")
            .otherwise("Severe")
        )
        .withColumn("date_partition", to_date(col("hour_start")))
        .select(
            "station_id",
            "hour_start",
            "aqi",
            "aqi_category",
            "dominant_pollutant",
            "pollutants_used",
            "sub_index_pm25",
            "sub_index_pm10",
            "sub_index_no2",
            "sub_index_so2",
            "sub_index_co",
            "sub_index_o3",
            "sub_index_nh3",
            "date_partition"
        )
    )

    aqi_hourly_final.createOrReplaceTempView("gold_aqi_hourly_stage")

    spark.sql(f"""
    MERGE INTO {catalog_name}.gold.aqi_hourly AS target
    USING gold_aqi_hourly_stage AS src
    ON target.station_id = src.station_id
       AND target.hour_start = src.hour_start
    WHEN MATCHED THEN
        UPDATE SET
            target.aqi = src.aqi,
            target.aqi_category = src.aqi_category,
            target.dominant_pollutant = src.dominant_pollutant,
            target.pollutants_used = src.pollutants_used,
            target.sub_index_pm25 = src.sub_index_pm25,
            target.sub_index_pm10 = src.sub_index_pm10,
            target.sub_index_no2 = src.sub_index_no2,
            target.sub_index_so2 = src.sub_index_so2,
            target.sub_index_co = src.sub_index_co,
            target.sub_index_o3 = src.sub_index_o3,
            target.sub_index_nh3 = src.sub_index_nh3,
            target.date_partition = src.date_partition
    WHEN NOT MATCHED THEN
        INSERT (
            station_id,
            hour_start,
            aqi,
            aqi_category,
            dominant_pollutant,
            pollutants_used,
            sub_index_pm25,
            sub_index_pm10,
            sub_index_no2,
            sub_index_so2,
            sub_index_co,
            sub_index_o3,
            sub_index_nh3,
            date_partition
        )
        VALUES (
            src.station_id,
            src.hour_start,
            src.aqi,
            src.aqi_category,
            src.dominant_pollutant,
            src.pollutants_used,
            src.sub_index_pm25,
            src.sub_index_pm10,
            src.sub_index_no2,
            src.sub_index_so2,
            src.sub_index_co,
            src.sub_index_o3,
            src.sub_index_nh3,
            src.date_partition
        )
    """)
    print(f"Calculated and upserted AQI into '{catalog_name}.gold.aqi_hourly'.")
else:
    print(f"Table '{catalog_name}.silver.readings_hourly' not present; schema initialized.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Daily AQI Table (`gold.aqi_daily`)

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {catalog_name}.gold.aqi_daily (
    station_id STRING COMMENT 'Station unique code',
    date DATE COMMENT 'Calendar date',
    max_aqi INT COMMENT 'Maximum hourly AQI recorded during the day',
    dominant_pollutant STRING COMMENT 'Dominant pollutant at peak AQI hour',
    aqi_category STRING COMMENT 'CPCB AQI Category for daily max AQI',
    hourly_records_count INT COMMENT 'Count of valid hourly AQI records in the day'
)
USING DELTA
PARTITIONED BY (date)
COMMENT 'Daily maximum AQI per station per calendar day'
""")

gold_hourly_exists = spark.catalog.tableExists(f"{catalog_name}.gold.aqi_hourly")

if gold_hourly_exists:
    # Rank hourly records within the day by aqi desc to find max AQI and peak dominant pollutant
    w_daily_rank = Window.partitionBy("station_id", "date_partition").orderBy(col("aqi").desc(), col("hour_start").desc())
    w_daily = Window.partitionBy("station_id", "date_partition")

    aqi_daily_stage = (
        spark.table(f"{catalog_name}.gold.aqi_hourly")
        .withColumn("hourly_records_count", count("aqi").over(w_daily))
        .withColumn("daily_rank", row_number().over(w_daily_rank))
        .filter(col("daily_rank") == 1)
        .select(
            col("station_id"),
            col("date_partition").alias("date"),
            col("aqi").alias("max_aqi"),
            col("dominant_pollutant"),
            col("aqi_category"),
            col("hourly_records_count").cast("int")
        )
    )

    aqi_daily_stage.createOrReplaceTempView("gold_aqi_daily_stage")

    spark.sql(f"""
    MERGE INTO {catalog_name}.gold.aqi_daily AS target
    USING gold_aqi_daily_stage AS src
    ON target.station_id = src.station_id
       AND target.date = src.date
    WHEN MATCHED THEN
        UPDATE SET
            target.max_aqi = src.max_aqi,
            target.dominant_pollutant = src.dominant_pollutant,
            target.aqi_category = src.aqi_category,
            target.hourly_records_count = src.hourly_records_count
    WHEN NOT MATCHED THEN
        INSERT (station_id, date, max_aqi, dominant_pollutant, aqi_category, hourly_records_count)
        VALUES (src.station_id, src.date, src.max_aqi, src.dominant_pollutant, src.aqi_category, src.hourly_records_count)
    """)
    print(f"Calculated and upserted daily AQI into '{catalog_name}.gold.aqi_daily'.")
else:
    print(f"Table '{catalog_name}.gold.aqi_hourly' not present; schema initialized.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Hourly Pattern Table (`gold.hourly_pattern`)

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {catalog_name}.gold.hourly_pattern (
    station_id STRING COMMENT 'Station unique code',
    month INT COMMENT 'Calendar month (1-12)',
    hour_of_day INT COMMENT 'Hour of day (0-23)',
    avg_pm25 DOUBLE COMMENT 'Average PM2.5 concentration for station-month-hour',
    avg_pm10 DOUBLE COMMENT 'Average PM10 concentration for station-month-hour',
    sample_count INT COMMENT 'Count of valid hourly observations aggregated'
)
USING DELTA
COMMENT 'Diurnal PM2.5 and PM10 hourly patterns by station and month'
""")

if silver_hourly_exists:
    pattern_stage = (
        spark.table(f"{catalog_name}.silver.readings_hourly")
        .filter((col("quality_flag") == "OK") & col("pollutant").isin("pm25", "pm10") & col("avg_value").isNotNull())
        .groupBy(
            col("station_id"),
            month(col("hour_start")).alias("month"),
            hour(col("hour_start")).alias("hour_of_day")
        )
        .agg(
            avg(when(col("pollutant") == "pm25", col("avg_value"))).alias("avg_pm25"),
            avg(when(col("pollutant") == "pm10", col("avg_value"))).alias("avg_pm10"),
            count("*").cast("int").alias("sample_count")
        )
    )

    pattern_stage.createOrReplaceTempView("gold_hourly_pattern_stage")

    spark.sql(f"""
    MERGE INTO {catalog_name}.gold.hourly_pattern AS target
    USING gold_hourly_pattern_stage AS src
    ON target.station_id = src.station_id
       AND target.month = src.month
       AND target.hour_of_day = src.hour_of_day
    WHEN MATCHED THEN
        UPDATE SET
            target.avg_pm25 = src.avg_pm25,
            target.avg_pm10 = src.avg_pm10,
            target.sample_count = src.sample_count
    WHEN NOT MATCHED THEN
        INSERT (station_id, month, hour_of_day, avg_pm25, avg_pm10, sample_count)
        VALUES (src.station_id, src.month, src.hour_of_day, src.avg_pm25, src.avg_pm10, src.sample_count)
    """)
    print(f"Calculated and upserted diurnal patterns into '{catalog_name}.gold.hourly_pattern'.")
else:
    print(f"Table '{catalog_name}.silver.readings_hourly' not present; schema initialized.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Station Ranking Table (`gold.station_ranking`)

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {catalog_name}.gold.station_ranking (
    month STRING COMMENT 'Year-Month string (YYYY-MM)',
    station_id STRING COMMENT 'Station unique code',
    station_name STRING COMMENT 'Station human-readable name',
    avg_aqi DOUBLE COMMENT 'Monthly average daily maximum AQI',
    days_poor_or_worse INT COMMENT 'Number of days with daily max AQI >= 201',
    days_with_aqi INT COMMENT 'Number of days with valid daily AQI recorded',
    rank INT COMMENT 'Ranking based on avg_aqi desc (NULL if days_with_aqi < 20)'
)
USING DELTA
COMMENT 'Monthly station ranking by average AQI and poor+ days'
""")

gold_daily_exists = spark.catalog.tableExists(f"{catalog_name}.gold.aqi_daily")
dim_station_exists = spark.catalog.tableExists(f"{catalog_name}.silver.dim_station")

if gold_daily_exists:
    daily_df = spark.table(f"{catalog_name}.gold.aqi_daily").filter(col("max_aqi").isNotNull())

    if dim_station_exists:
        dim_station_df = spark.table(f"{catalog_name}.silver.dim_station").select("station_id", "station_name")
        daily_with_names = daily_df.join(dim_station_df, on="station_id", how="left")
    else:
        daily_with_names = daily_df.withColumn("station_name", col("station_id"))

    monthly_stats = (
        daily_with_names
        .groupBy(
            date_format(col("date"), "yyyy-MM").alias("month"),
            col("station_id"),
            coalesce(col("station_name"), col("station_id")).alias("station_name")
        )
        .agg(
            avg(col("max_aqi")).alias("avg_aqi"),
            spark_sum(when(col("max_aqi") >= 201, 1).otherwise(0)).cast("int").alias("days_poor_or_worse"),
            count("max_aqi").cast("int").alias("days_with_aqi")
        )
    )

    # Window for ranking: Order by avg_aqi DESC partitioned by month for stations meeting threshold (>= 20 days)
    w_rank = Window.partitionBy("month").orderBy(col("avg_aqi").desc())

    ranked_df = (
        monthly_stats
        .withColumn(
            "rank",
            when(col("days_with_aqi") >= 20, dense_rank().over(w_rank)).otherwise(None).cast("int")
        )
        .select(
            "month",
            "station_id",
            "station_name",
            "avg_aqi",
            "days_poor_or_worse",
            "days_with_aqi",
            "rank"
        )
    )

    ranked_df.createOrReplaceTempView("gold_station_ranking_stage")

    spark.sql(f"""
    MERGE INTO {catalog_name}.gold.station_ranking AS target
    USING gold_station_ranking_stage AS src
    ON target.month = src.month
       AND target.station_id = src.station_id
    WHEN MATCHED THEN
        UPDATE SET
            target.station_name = src.station_name,
            target.avg_aqi = src.avg_aqi,
            target.days_poor_or_worse = src.days_poor_or_worse,
            target.days_with_aqi = src.days_with_aqi,
            target.rank = src.rank
    WHEN NOT MATCHED THEN
        INSERT (month, station_id, station_name, avg_aqi, days_poor_or_worse, days_with_aqi, rank)
        VALUES (src.month, src.station_id, src.station_name, src.avg_aqi, src.days_poor_or_worse, src.days_with_aqi, src.rank)
    """)
    print(f"Calculated and upserted station rankings into '{catalog_name}.gold.station_ranking'.")
else:
    print(f"Table '{catalog_name}.gold.aqi_daily' not present; schema initialized.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Data Quality Audit Table (`gold.data_quality`)

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {catalog_name}.gold.data_quality (
    station_id STRING COMMENT 'Station unique code',
    month STRING COMMENT 'Year-Month string (YYYY-MM)',
    pollutant STRING COMMENT 'Standard pollutant identifier',
    expected_readings INT COMMENT 'Calculated expected readings (days in month * 96)',
    ok_count INT COMMENT 'Count of valid OK readings',
    missing_count INT COMMENT 'Count of MISSING readings',
    negative_count INT COMMENT 'Count of NEGATIVE readings',
    above_range_count INT COMMENT 'Count of ABOVE_RANGE readings',
    stuck_count INT COMMENT 'Count of STUCK readings',
    pct_ok DOUBLE COMMENT 'Percentage of readings flagged as OK'
)
USING DELTA
COMMENT 'Monthly data quality tracking by station and pollutant'
""")

silver_15min_exists = spark.catalog.tableExists(f"{catalog_name}.silver.readings_15min")

if silver_15min_exists:
    dq_stage = (
        spark.table(f"{catalog_name}.silver.readings_15min")
        .groupBy(
            col("station_id"),
            date_format(col("reading_ts"), "yyyy-MM").alias("month"),
            col("pollutant")
        )
        .agg(
            # Expected readings in a calendar month (4 readings per hour * 24 hours = 96 readings/day)
            # Days in month = 28, 29, 30, or 31 based on the month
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
            "station_id",
            "month",
            "pollutant",
            "expected_readings",
            "ok_count",
            "missing_count",
            "negative_count",
            "above_range_count",
            "stuck_count",
            "pct_ok"
        )
    )

    dq_stage.createOrReplaceTempView("gold_data_quality_stage")

    spark.sql(f"""
    MERGE INTO {catalog_name}.gold.data_quality AS target
    USING gold_data_quality_stage AS src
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
        INSERT (
            station_id,
            month,
            pollutant,
            expected_readings,
            ok_count,
            missing_count,
            negative_count,
            above_range_count,
            stuck_count,
            pct_ok
        )
        VALUES (
            src.station_id,
            src.month,
            src.pollutant,
            src.expected_readings,
            src.ok_count,
            src.missing_count,
            src.negative_count,
            src.above_range_count,
            src.stuck_count,
            src.pct_ok
        )
    """)
    print(f"Calculated and upserted data quality metrics into '{catalog_name}.gold.data_quality'.")
else:
    print(f"Table '{catalog_name}.silver.readings_15min' not present; schema initialized.")
