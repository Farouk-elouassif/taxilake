"""
    this script is the responsable for transforming and loading data 
    to silver layer, it includes:
        - extracting diffrent entities from the data
        - cleaning data from duplicates, NaN, Null values etc
        - prepare data for the buiness aggregations in gold
"""

# 1. import libraries and bronze data
# 2. run the extract script
# 2. clean data:
#   - fix the payement type : ['CASH', 'Credit', 'CREDIT', 'Cash', 'No Charge', 'Dispute']
#   - the rate_code col is all nuls, needs to be fixed.
# 3. extract diffrent entities (vendors, rate_codes, payemnt_types)
# 4. for each entity augment data by adding desc etc


import os
import json
import logging
from datetime import datetime

from delta.tables import DeltaTable
from pyspark.sql.functions import (
    col,
    upper,
    trim,
    to_timestamp,
    when,
    year,
    month,
    sha2,
    to_json,
    struct
)

import settings


logger = logging.getLogger(__name__)

logging.basicConfig(
    filename=settings.LOG_FILE,
    encoding="utf-8",
    level=logging.DEBUG,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s"
)


def load_bronze_data(spark):
    """
    Load the Bronze Delta table and return the data for the
    current Silver processing window.

    Incremental strategy:
        - The watermark stores the last successfully processed month.
        - The next month is the month to process.
        - A one-month lookback captures late-arriving data.
        - The watermark is only updated after the Silver MERGE succeeds.

    Example:

        Watermark = 2025-01
        Processing month = 2025-02

        Processing window:
            2025-01-01 <= pickup_datetime < 2025-03-01

        This includes February data and late-arriving January data.

    Returns:
        tuple:
            incremental_df: DataFrame containing the processing window.
            new_watermark: Month that should become the new watermark.
    """

    bronze_path = settings.BRONZE_PATH
    watermark_path = settings.SILVER_WATERMARK_FILE

    if not os.path.exists(bronze_path):
        logger.error(
            f"Bronze layer path does not exist: {bronze_path}"
        )
        return None, None

    watermark = None

    if os.path.exists(watermark_path):
        try:
            with open(watermark_path, "r") as f:
                state = json.load(f)

            watermark = state.get("last_processed_month")

        except json.JSONDecodeError:
            logger.warning(
                f"Could not parse {watermark_path}. "
                "Starting Silver processing from the beginning."
            )

    bronze_df = (
        spark.read
        .format("delta")
        .load(bronze_path)
    )

    if watermark is None:

        first_month = (
            bronze_df
            .select(
                year("Trip_Pickup_DateTime").alias("year"),
                month("Trip_Pickup_DateTime").alias("month")
            )
            .orderBy("year", "month")
            .first()
        )

        if first_month is None:
            logger.info("Bronze Delta table is empty.")
            return None, None

        processing_month = datetime(
            first_month["year"],
            first_month["month"],
            1
        )

    else:

        watermark_date = datetime.strptime(
            watermark,
            "%Y-%m"
        )

        if watermark_date.month == 12:
            processing_month = datetime(
                watermark_date.year + 1,
                1,
                1
            )
        else:
            processing_month = datetime(
                watermark_date.year,
                watermark_date.month + 1,
                1
            )

    if processing_month.month == 1:
        window_start = datetime(
            processing_month.year - 1,
            12,
            1
        )
    else:
        window_start = datetime(
            processing_month.year,
            processing_month.month - 1,
            1
        )

    if processing_month.month == 12:
        window_end = datetime(
            processing_month.year + 1,
            1,
            1
        )
    else:
        window_end = datetime(
            processing_month.year,
            processing_month.month + 1,
            1
        )

    bronze_df = bronze_df.withColumn(
        "Trip_Pickup_DateTime",
        to_timestamp("Trip_Pickup_DateTime")
    )

    incremental_df = bronze_df.filter(
        (col("Trip_Pickup_DateTime") >= window_start) &
        (col("Trip_Pickup_DateTime") < window_end)
    )

    new_watermark = processing_month.strftime("%Y-%m")

    logger.info(
        f"Processing Silver window: "
        f"{window_start.strftime('%Y-%m-%d')} -> "
        f"{window_end.strftime('%Y-%m-%d')}"
    )

    return incremental_df, new_watermark


def clean_data(df):
    """
    Clean and standardize the Bronze data using Spark transformations.

    Cleaning rules are based on the NYC TLC EDA:

        - Standardize column names to lowercase snake_case.
        - Rename legacy column names to the Silver schema.
        - Cast pickup and dropoff timestamps to TimestampType.
        - Remove exact duplicate rows.
        - Remove trips with invalid timestamp ordering.
        - Remove unrealistic trip durations.
        - Keep passenger counts between 1 and 6.
        - Normalize payment_type values.
        - Normalize missing rate_code values.
        - Nullify coordinates outside the NYC bounding box.
        - Keep zero-distance trips.
        - Generate a deterministic record hash.
    """

    if df is None:
        return None

    logger.info("Starting data cleaning process...")

    standardized_columns = [
        str(column).strip().lower().replace(" ", "_")
        for column in df.columns
    ]

    df = df.toDF(*standardized_columns)

    rename_map = {
        "trip_pickup_datetime": "pickup_datetime",
        "tpep_pickup_datetime": "pickup_datetime",
        "lpep_pickup_datetime": "pickup_datetime",

        "trip_dropoff_datetime": "dropoff_datetime",
        "tpep_dropoff_datetime": "dropoff_datetime",
        "lpep_dropoff_datetime": "dropoff_datetime",

        "trip_distance": "trip_distance",

        "start_lon": "start_lon",
        "start_lat": "start_lat",
        "end_lon": "end_lon",
        "end_lat": "end_lat",

        "fare_amt": "fare_amount",
        "tip_amt": "tip_amount",
        "tolls_amt": "tolls_amount",
        "total_amt": "total_amount",

        "payment_type": "payment_type",
        "rate_code": "rate_code"
    }

    for old_name, new_name in rename_map.items():

        if old_name in df.columns and new_name not in df.columns:

            df = df.withColumnRenamed(
                old_name,
                new_name
            )

    if "pickup_datetime" in df.columns:
        df = df.withColumn(
            "pickup_datetime",
            to_timestamp("pickup_datetime")
        )

    if "dropoff_datetime" in df.columns:
        df = df.withColumn(
            "dropoff_datetime",
            to_timestamp("dropoff_datetime")
        )

    df = df.dropDuplicates()

    if (
        "pickup_datetime" in df.columns
        and "dropoff_datetime" in df.columns
    ):

        df = df.filter(
            col("dropoff_datetime") > col("pickup_datetime")
        )

        duration_minutes = (
            (
                col("dropoff_datetime").cast("long")
                - col("pickup_datetime").cast("long")
            ) / 60
        )

        df = df.filter(
            duration_minutes <= 1440
        )

    if "passenger_count" in df.columns:

        df = df.filter(
            col("passenger_count").between(1, 6)
        )

    if "payment_type" in df.columns:

        df = df.withColumn(
            "payment_type",
            upper(trim(col("payment_type")))
        )

    if "rate_code" in df.columns:

        df = df.withColumn(
            "rate_code",
            col("rate_code").cast("string")
        )

    if "start_lon" in df.columns:

        df = df.withColumn(
            "start_lon",
            when(
                col("start_lon").between(-74.5, -73.5),
                col("start_lon")
            )
        )

    if "start_lat" in df.columns:

        df = df.withColumn(
            "start_lat",
            when(
                col("start_lat").between(40.4, 41.0),
                col("start_lat")
            )
        )

    if "end_lon" in df.columns:

        df = df.withColumn(
            "end_lon",
            when(
                col("end_lon").between(-74.5, -73.5),
                col("end_lon")
            )
        )

    if "end_lat" in df.columns:

        df = df.withColumn(
            "end_lat",
            when(
                col("end_lat").between(40.4, 41.0),
                col("end_lat")
            )
        )

    hash_columns = [
        "vendor_name",
        "pickup_datetime",
        "dropoff_datetime",
        "passenger_count",
        "trip_distance",
        "start_lon",
        "start_lat",
        "end_lon",
        "end_lat",
        "fare_amount",
        "tip_amount",
        "tolls_amount",
        "total_amount",
        "payment_type",
        "rate_code"
    ]

    hash_columns = [
        column
        for column in hash_columns
        if column in df.columns
    ]

    df = df.withColumn(
        "record_hash",
        sha2(
            to_json(
                struct(
                    *[
                        col(column)
                        for column in hash_columns
                    ]
                )
            ),
            256
        )
    )

    logger.info("Finished data cleaning.")

    return df


def extract_entities(df):
    """
    Extract dimension entities from the cleaned trip DataFrame.

    Entities:
        - vendors
        - rate_codes
        - payment_types

    New values are discovered automatically from the data.
    No hardcoded vendor or payment mappings are required.
    """

    if df is None:
        return {}

    logger.info(
        "Extracting entities for dimensional modeling..."
    )

    entities = {}

    if "vendor_name" in df.columns:

        entities["vendors"] = (
            df.select("vendor_name")
            .dropDuplicates()
        )

    if "rate_code" in df.columns:

        entities["rate_codes"] = (
            df.select("rate_code")
            .dropDuplicates()
        )

    if "payment_type" in df.columns:

        entities["payment_types"] = (
            df.select("payment_type")
            .dropDuplicates()
        )

    logger.info(
        f"Extracted {len(entities)} entities."
    )

    return entities


def save_to_silver(spark, fact_df, entities_dict):
    """
    Save the cleaned fact table and dimension tables to Silver.

    Fact table:
        Uses Delta MERGE with record_hash to make the process
        idempotent across overlapping lookback windows.

    Dimension tables:
        Use their natural key to insert only new entities.
    """

    silver_path = settings.SILVER_PATH

    os.makedirs(
        silver_path,
        exist_ok=True
    )

    logger.info(
        "Saving fact and dimension tables to Silver."
    )

    if fact_df is not None:

        fact_path = os.path.join(
            silver_path,
            "fact_trips"
        )

        if not os.path.exists(fact_path):

            (
                fact_df.write
                .format("delta")
                .mode("overwrite")
                .save(fact_path)
            )

            logger.info(
                f"Created fact table: {fact_path}"
            )

        else:

            delta_table = DeltaTable.forPath(
                spark,
                fact_path
            )

            (
                delta_table.alias("target")
                .merge(
                    fact_df.alias("source"),
                    "target.record_hash = source.record_hash"
                )
                .whenNotMatchedInsertAll()
                .execute()
            )

            logger.info(
                "Merged fact data into Silver."
            )

    for entity_name, entity_df in entities_dict.items():

        if entity_df is None:
            continue

        if entity_df.limit(1).count() == 0:
            continue

        dimension_path = os.path.join(
            silver_path,
            f"dim_{entity_name}"
        )

        if not os.path.exists(dimension_path):

            (
                entity_df.write
                .format("delta")
                .mode("overwrite")
                .save(dimension_path)
            )

            logger.info(
                f"Created dimension table: {entity_name}"
            )

            continue

        delta_table = DeltaTable.forPath(
            spark,
            dimension_path
        )

        natural_key = entity_df.columns[0]

        (
            delta_table.alias("target")
            .merge(
                entity_df.alias("source"),
                f"target.{natural_key} = source.{natural_key}"
            )
            .whenNotMatchedInsertAll()
            .execute()
        )

        logger.info(
            f"Merged dimension table: {entity_name}"
        )

    logger.info(
        "Silver tables saved successfully."
    )


def update_watermark(new_watermark):
    """
    Update the Silver watermark after a successful Silver load.
    """

    watermark_path = settings.SILVER_WATERMARK_FILE

    state = {
        "last_processed_month": new_watermark,
        "updated_at": datetime.now().isoformat()
    }

    with open(watermark_path, "w") as f:
        json.dump(
            state,
            f,
            indent=4
        )

    logger.info(
        f"Silver watermark updated to {new_watermark}."
    )


def transform_silver(spark):
    """
    Run the complete Silver transformation process.

    The watermark is updated only after all Silver tables
    have been successfully written.
    """

    logger.info(
        "Starting Silver transformation."
    )

    df, new_watermark = load_bronze_data(spark)

    if df is None:
        logger.info(
            "No Bronze data available for Silver processing."
        )
        return

    df = clean_data(df)

    if df is None:
        logger.info(
            "No data remaining after cleaning."
        )
        return

    entities = extract_entities(df)

    save_to_silver(
        spark,
        df,
        entities
    )

    update_watermark(
        new_watermark
    )

    logger.info(
        "Silver transformation completed successfully."
    )


