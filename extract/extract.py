"""
Extract source data and load it into the Bronze Delta layer.
"""

import logging
import os
import json
from datetime import datetime
import settings
from pyspark.sql.functions import (
    to_timestamp,
    year,
    month,
    dayofmonth
)


logger = logging.getLogger(__name__)

logging.basicConfig(
    filename=settings.LOG_FILE,
    encoding="utf-8",
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s"
)


def load_data(spark, path):
    """
    Read a source Parquet file using Spark.

    Returns:
        Spark DataFrame or None if the file should be skipped.
    """

    if not os.path.exists(path):
        logger.error(f"File not found: {path}")
        return None

    processed_files_path = settings.PROCESSED_FILES_FILE
    processed_files = {}

    if os.path.exists(processed_files_path):

        try:
            with open(processed_files_path, "r") as f:
                processed_files = json.load(f)

        except json.JSONDecodeError:

            logger.warning(
                f"Could not parse {processed_files_path}. "
                "Assuming no files have been processed yet."
            )

    filename = os.path.basename(path)

    if filename in processed_files and processed_files[filename].get("status") == "success":
        logger.info(f"File {filename} is already processed. Skipping.")
        return None

    logger.info(f"Reading source file: {path}")

    try:

        df = spark.read.parquet(path)
        logger.info(f"Successfully loaded {filename}.")
        return df
    
    except Exception as e:
        logger.error(f"Failed to read {path}: {e}")
        return None


def add_partition_columns(df):
    """
    Add year, month and day columns based on pickup datetime.
    """

    if df is None:
        return None

    pickup_column = "Trip_Pickup_DateTime"

    logger.info(f"Creating partition columns using {pickup_column}.")

    df = df.withColumn(pickup_column, to_timestamp(pickup_column))
    df = df.withColumn("year", year(pickup_column))
    df = df.withColumn("month", month(pickup_column))
    df = df.withColumn("day", dayofmonth(pickup_column))

    return df


def write_to_bronze(df):
    """
    Write the DataFrame to the Bronze Delta table.
    """

    logger.info(f"Writing data to Bronze Delta table: {settings.BRONZE_PATH}")

    try:
        (
            df.write
            .format("delta")
            .mode("append")
            .partitionBy("year", "month")
            .save(settings.BRONZE_PATH)
        )
        logger.info("Successfully written data to Bronze Delta table.")

    except Exception as e:
        logger.error(f"Failed to write to Bronze Delta table: {e}")
        raise

def mark_as_processed(filename):
    """
    Mark a source file as successfully processed.
    """

    processed_files_path = settings.PROCESSED_FILES_FILE
    processed_files = {}

    if os.path.exists(processed_files_path):
        try:
            with open(processed_files_path, "r") as f:
                processed_files = json.load(f)
        except json.JSONDecodeError:
            logger.warning(
                f"Could not parse {processed_files_path}. "
                "Starting with an empty processed-files list."
            )
    processed_files[filename] = {
        "status": "success",
        "processed_at": datetime.now().isoformat()
    }
    with open(processed_files_path, "w") as f:

        json.dump(processed_files, f, indent=4)

    logger.info(f"Marked {filename} as processed.")


def extract(spark):
    """
    Extract source Parquet files and write them
    to the Bronze Delta table.
    """

    taxidata_dir = settings.TAXIDATA_DIR

    if not os.path.exists(taxidata_dir):
        logger.error(f"Data directory {taxidata_dir} not found.")
        return

    for filename in os.listdir(taxidata_dir):
        if not filename.endswith(".parquet"):
            continue
        filepath = os.path.join(taxidata_dir, filename)
        logger.info(f"Processing {filepath}")
        df = load_data(spark, filepath)
        if df is None:
            continue
        df = add_partition_columns(df)
        write_to_bronze(df)
        mark_as_processed(filename)
    logger.info("Bronze extraction completed.")
