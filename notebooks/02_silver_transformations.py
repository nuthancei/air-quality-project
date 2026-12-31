# Databricks notebook source
# COMMAND ----------

# MAGIC %md
# MAGIC # Delhi Air Quality Monitoring System - Silver Transformations
# MAGIC 
# MAGIC This notebook processes raw sensor readings from `bronze.readings_raw` into cleansed Silver tables:
# MAGIC 1. `silver.dim_station`: Dimension table of 6 monitoring stations with geographic coordinates.
# MAGIC 2. `silver.quarantine`: Corrupted, unparseable, or invalid records isolated for audit and investigation.
# MAGIC 3. `silver.readings_15min`: Standardized 15-minute readings (`station_id`, `reading_ts TIMESTAMP_NTZ`, `pollutant`, `value DOUBLE`, `unit`, `quality_flag`), partitioned by `DATE(reading_ts)`.
# MAGIC    - Quality flags: `OK`, `MISSING`, `NEGATIVE`, `ABOVE_RANGE`, `STUCK`.
# MAGIC 4. `silver.readings_hourly`: Hourly aggregated readings requiring at least 3 of 4 valid 15-minute observations, partitioned by `DATE(hour_start)`.

# COMMAND ----------

dbutils.widgets.text("catalog_name", "air_quality", "Catalog Name")
catalog_name = dbutils.widgets.get("catalog_name").strip()
print(f"Target Catalog: {catalog_name}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1. Station Dimension Table (`silver.dim_station`)

# COMMAND ----------

# Create silver.dim_station table if not exists
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {catalog_name}.silver.dim_station (
    station_id STRING NOT NULL COMMENT 'Unique identifier for monitoring station',
    station_name STRING NOT NULL COMMENT 'Full station location name',
    agency STRING NOT NULL COMMENT 'Operating environmental agency (CPCB/DPCC)',
    latitude DOUBLE NOT NULL COMMENT 'Station geographic latitude coordinate',
    longitude DOUBLE NOT NULL COMMENT 'Station geographic longitude coordinate',
    updated_at TIMESTAMP COMMENT 'Record upsert timestamp',
    CONSTRAINT pk_dim_station PRIMARY KEY (station_id)
)
COMMENT 'Dimension table containing Delhi ambient air quality monitoring stations and geographic coordinates'
""")
print(f"Table '{catalog_name}.silver.dim_station' verified/created.")

# COMMAND ----------

# Station metadata with geographic coordinates for the 6 target stations
stations_data = [
    ("anand_vihar", "Anand Vihar, DPCC", "DPCC", 28.6468, 77.3160),
    ("ito", "ITO, CPCB", "CPCB", 28.6289, 77.2405),
    ("shadipur", "Shadipur, CPCB", "CPCB", 28.6515, 77.1581),
    ("ihbas", "IHBAS Dilshad Garden, CPCB", "CPCB", 28.6811, 77.3152),
    ("sirifort", "Sirifort, CPCB", "CPCB", 28.5504, 77.2159),
    ("sri_aurobindo_marg", "Sri Aurobindo Marg, DPCC", "DPCC", 28.5313, 77.1901),
]

station_df = spark.createDataFrame(
    stations_data,
    ["station_id", "station_name", "agency", "latitude", "longitude"]
)
station_df.createOrReplaceTempView("source_stations")

spark.sql(f"""
MERGE INTO {catalog_name}.silver.dim_station AS target
USING source_stations AS src
ON target.station_id = src.station_id
WHEN MATCHED THEN
    UPDATE SET
        target.station_name = src.station_name,
        target.agency = src.agency,
        target.latitude = src.latitude,
        target.longitude = src.longitude,
        target.updated_at = current_timestamp()
WHEN NOT MATCHED THEN
    INSERT (station_id, station_name, agency, latitude, longitude, updated_at)
    VALUES (src.station_id, src.station_name, src.agency, src.latitude, src.longitude, current_timestamp())
""")
print(f"Successfully upserted 6 stations into '{catalog_name}.silver.dim_station'.")

# COMMAND ----------

display(spark.table(f"{catalog_name}.silver.dim_station"))

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2. Quarantine Table (`silver.quarantine`)

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {catalog_name}.silver.quarantine (
    source_file STRING COMMENT 'Original file path from bronze metadata',
    ingested_at TIMESTAMP COMMENT 'Ingestion timestamp from bronze metadata',
    raw_payload STRING COMMENT 'Serialized raw record content or rescued data',
    quarantine_reason STRING COMMENT 'Specific data quality or schema violation reason',
    quarantined_at TIMESTAMP COMMENT 'Timestamp when record was routed to quarantine'
)
COMMENT 'Quarantine storage for malformed, corrupted, or unparseable raw sensor records'
""")
print(f"Table '{catalog_name}.silver.quarantine' verified/created.")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3. 15-Minute Cleansed Readings (`silver.readings_15min`)

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {catalog_name}.silver.readings_15min (
    station_id STRING NOT NULL COMMENT 'Identifier referencing silver.dim_station',
    reading_ts TIMESTAMP_NTZ NOT NULL COMMENT 'Observation timestamp without timezone offset',
    pollutant STRING NOT NULL COMMENT 'Standardized pollutant code (pm25, pm10, no2, nh3, so2, co, o3)',
    value DOUBLE COMMENT 'Measurement concentration value',
    unit STRING NOT NULL COMMENT 'Measurement unit of concentration',
    quality_flag STRING NOT NULL COMMENT 'Validation flag: OK, MISSING, NEGATIVE, ABOVE_RANGE, STUCK',
    reading_date DATE GENERATED ALWAYS AS (DATE(reading_ts)) COMMENT 'Date partition column'
)
PARTITIONED BY (reading_date)
COMMENT 'Cleansed 15-minute sensor observations partitioned by reading date with quality flags'
""")
print(f"Table '{catalog_name}.silver.readings_15min' verified/created.")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 4. Hourly Aggregated Readings (`silver.readings_hourly`)

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {catalog_name}.silver.readings_hourly (
    station_id STRING NOT NULL COMMENT 'Identifier referencing silver.dim_station',
    hour_start TIMESTAMP_NTZ NOT NULL COMMENT 'Start of the 1-hour aggregation window',
    pollutant STRING NOT NULL COMMENT 'Standardized pollutant code',
    avg_value DOUBLE COMMENT 'Arithmetic average concentration across valid 15-minute readings',
    min_value DOUBLE COMMENT 'Minimum concentration observed during the hour',
    max_value DOUBLE COMMENT 'Maximum concentration observed during the hour',
    reading_count INT NOT NULL COMMENT 'Total count of 15-minute observations in the hour',
    valid_reading_count INT NOT NULL COMMENT 'Count of valid (OK) 15-minute observations',
    quality_flag STRING NOT NULL COMMENT 'Hourly aggregation flag: OK (>= 3 valid readings) or INSUFFICIENT_DATA',
    hour_date DATE GENERATED ALWAYS AS (DATE(hour_start)) COMMENT 'Date partition column'
)
PARTITIONED BY (hour_date)
COMMENT 'Hourly aggregated air quality observations requiring at least 3 of 4 valid readings per hour'
""")
print(f"Table '{catalog_name}.silver.readings_hourly' verified/created.")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 5. Transformation Logic & Pipeline Execution

# COMMAND ----------

from pyspark.sql.functions import (
    col,
    lit,
    to_timestamp_ntz,
    current_timestamp,
    when,
    lag,
    to_json,
    struct,
    lower,
    trim,
    date_trunc,
    count,
    avg,
    min as spark_min,
    max as spark_max,
    sum as spark_sum,
)
from pyspark.sql.window import Window

# Check if bronze.readings_raw exists and contains data
bronze_table = f"{catalog_name}.bronze.readings_raw"

if spark.catalog.tableExists(bronze_table):
    bronze_df = spark.table(bronze_table)
    
    # -------------------------------------------------------------------------
    # A. Quarantine Corrupted & Rescued Records
    # -------------------------------------------------------------------------
    has_rescued = "_rescued_data" in bronze_df.columns
    quarantine_rescued_df = (
        bronze_df
        .filter(col("_rescued_data").isNotNull())
        .select(
            col("_source_file").alias("source_file"),
            col("_ingested_at").alias("ingested_at"),
            col("_rescued_data").alias("raw_payload"),
            lit("Rescued corrupted data during Auto Loader ingestion").alias("quarantine_reason"),
            current_timestamp().alias("quarantined_at")
        )
        if has_rescued else None
    )

    if quarantine_rescued_df and quarantine_rescued_df.count() > 0:
        quarantine_rescued_df.write.format("delta").mode("append").saveAsTable(f"{catalog_name}.silver.quarantine")
        print(f"Quarantined {quarantine_rescued_df.count()} rescued records.")

    # -------------------------------------------------------------------------
    # B. Melt / Unpivot & Standardize 15-Minute Readings
    # -------------------------------------------------------------------------
    # Standard pollutant specifications: (source_col/target_col, unit, max_threshold)
    pollutant_specs = [
        ("pm25", "µg/m³", 1000.0),
        ("pm10", "µg/m³", 1500.0),
        ("no2", "µg/m³", 1000.0),
        ("nh3", "µg/m³", 1500.0),
        ("so2", "µg/m³", 1000.0),
        ("co", "mg/m³", 100.0),
        ("o3", "µg/m³", 1000.0),
    ]

    valid_stations = [s[0] for s in stations_data]
    
    # Ensure required base columns exist
    bronze_cols = [c.lower() for c in bronze_df.columns]
    ts_col = "timestamp" if "timestamp" in bronze_cols else ("reading_ts" if "reading_ts" in bronze_cols else None)
    st_col = "station_id" if "station_id" in bronze_cols else ("station" if "station" in bronze_cols else None)

    if ts_col and st_col:
        base_df = bronze_df.withColumn("clean_station_id", lower(trim(col(st_col))))
        
        # Route unknown station records to quarantine
        quarantine_stations_df = (
            base_df
            .filter(~col("clean_station_id").isin(valid_stations) | col("clean_station_id").isNull())
            .select(
                col("_source_file").alias("source_file"),
                col("_ingested_at").alias("ingested_at"),
                to_json(struct("*")).alias("raw_payload"),
                lit("Invalid or unknown station_id").alias("quarantine_reason"),
                current_timestamp().alias("quarantined_at")
            )
        )
        if quarantine_stations_df.count() > 0:
            quarantine_stations_df.write.format("delta").mode("append").saveAsTable(f"{catalog_name}.silver.quarantine")

        # Parse timestamp to TIMESTAMP_NTZ
        parsed_df = (
            base_df
            .filter(col("clean_station_id").isin(valid_stations))
            .withColumn("parsed_ts", to_timestamp_ntz(col(ts_col)))
        )

        # Route unparseable timestamp records to quarantine
        quarantine_ts_df = (
            parsed_df
            .filter(col("parsed_ts").isNull())
            .select(
                col("_source_file").alias("source_file"),
                col("_ingested_at").alias("ingested_at"),
                to_json(struct("*")).alias("raw_payload"),
                lit("Unparseable timestamp").alias("quarantine_reason"),
                current_timestamp().alias("quarantined_at")
            )
        )
        if quarantine_ts_df.count() > 0:
            quarantine_ts_df.write.format("delta").mode("append").saveAsTable(f"{catalog_name}.silver.quarantine")

        valid_base_df = parsed_df.filter(col("parsed_ts").isNotNull())

        # Unpivot pollutant measurements
        unpivoted_dfs = []
        for p_name, p_unit, p_upper in pollutant_specs:
            # Look for pollutant column case-insensitively
            matched_col = None
            for c in valid_base_df.columns:
                if c.lower() == p_name or c.upper() == p_name.upper():
                    matched_col = c
                    break
            
            if matched_col:
                p_df = (
                    valid_base_df
                    .select(
                        col("clean_station_id").alias("station_id"),
                        col("parsed_ts").alias("reading_ts"),
                        lit(p_name).alias("pollutant"),
                        col(matched_col).cast("double").alias("value"),
                        lit(p_unit).alias("unit"),
                        lit(p_upper).alias("upper_threshold")
                    )
                )
                unpivoted_dfs.append(p_df)

        if unpivoted_dfs:
            from functools import reduce
            combined_readings_df = reduce(lambda a, b: a.unionByName(b), unpivoted_dfs)

            # Evaluate quality flags:
            # Window for STUCK detection (same reading for >= 3 consecutive 15-min intervals)
            stuck_window = Window.partitionBy("station_id", "pollutant").orderBy("reading_ts")

            flagged_df = (
                combined_readings_df
                .withColumn("prev_val_1", lag("value", 1).over(stuck_window))
                .withColumn("prev_val_2", lag("value", 2).over(stuck_window))
                .withColumn(
                    "quality_flag",
                    when(col("value").isNull(), "MISSING")
                    .when(col("value") < 0, "NEGATIVE")
                    .when(col("value") > col("upper_threshold"), "ABOVE_RANGE")
                    .when(
                        (col("value") == col("prev_val_1")) & (col("value") == col("prev_val_2")),
                        "STUCK"
                    )
                    .otherwise("OK")
                )
                .select("station_id", "reading_ts", "pollutant", "value", "unit", "quality_flag")
            )

            flagged_df.createOrReplaceTempView("silver_readings_15min_incoming")

            spark.sql(f"""
            MERGE INTO {catalog_name}.silver.readings_15min AS target
            USING silver_readings_15min_incoming AS src
            ON target.station_id = src.station_id
               AND target.reading_ts = src.reading_ts
               AND target.pollutant = src.pollutant
            WHEN MATCHED THEN
                UPDATE SET
                    target.value = src.value,
                    target.unit = src.unit,
                    target.quality_flag = src.quality_flag
            WHEN NOT MATCHED THEN
                INSERT (station_id, reading_ts, pollutant, value, unit, quality_flag)
                VALUES (src.station_id, src.reading_ts, src.pollutant, src.value, src.unit, src.quality_flag)
            """)
            print(f"Upserted 15-minute readings into '{catalog_name}.silver.readings_15min'.")

            # -----------------------------------------------------------------
            # C. Hourly Aggregation (Requires >= 3 of 4 valid readings)
            # -----------------------------------------------------------------
            hourly_agg_df = (
                flagged_df
                .groupBy(
                    col("station_id"),
                    date_trunc("hour", col("reading_ts")).cast("timestamp_ntz").alias("hour_start"),
                    col("pollutant")
                )
                .agg(
                    count("*").cast("int").alias("reading_count"),
                    spark_sum(when(col("quality_flag") == "OK", 1).otherwise(0)).cast("int").alias("valid_reading_count"),
                    avg(when(col("quality_flag") == "OK", col("value"))).alias("avg_value"),
                    spark_min(when(col("quality_flag") == "OK", col("value"))).alias("min_value"),
                    spark_max(when(col("quality_flag") == "OK", col("value"))).alias("max_value")
                )
                .withColumn(
                    "quality_flag",
                    when(col("valid_reading_count") >= 3, "OK").otherwise("INSUFFICIENT_DATA")
                )
                .select(
                    "station_id",
                    "hour_start",
                    "pollutant",
                    "avg_value",
                    "min_value",
                    "max_value",
                    "reading_count",
                    "valid_reading_count",
                    "quality_flag"
                )
            )

            hourly_agg_df.createOrReplaceTempView("silver_readings_hourly_incoming")

            spark.sql(f"""
            MERGE INTO {catalog_name}.silver.readings_hourly AS target
            USING silver_readings_hourly_incoming AS src
            ON target.station_id = src.station_id
               AND target.hour_start = src.hour_start
               AND target.pollutant = src.pollutant
            WHEN MATCHED THEN
                UPDATE SET
                    target.avg_value = src.avg_value,
                    target.min_value = src.min_value,
                    target.max_value = src.max_value,
                    target.reading_count = src.reading_count,
                    target.valid_reading_count = src.valid_reading_count,
                    target.quality_flag = src.quality_flag
            WHEN NOT MATCHED THEN
                INSERT (
                    station_id,
                    hour_start,
                    pollutant,
                    avg_value,
                    min_value,
                    max_value,
                    reading_count,
                    valid_reading_count,
                    quality_flag
                )
                VALUES (
                    src.station_id,
                    src.hour_start,
                    src.pollutant,
                    src.avg_value,
                    src.min_value,
                    src.max_value,
                    src.reading_count,
                    src.valid_reading_count,
                    src.quality_flag
                )
            """)
            print(f"Upserted hourly aggregations into '{catalog_name}.silver.readings_hourly'.")
else:
    print(f"Source table '{bronze_table}' does not exist yet. Schema tables have been initialized.")
