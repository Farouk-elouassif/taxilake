""" 
    this script is desing for the extract part
    of the data pipline.
"""

# 1. import used libraries
# 2. setup logger: DEBUG | INGO | WARNING | ERROR | CRITICAL (used for important situations)
# 3. get paths and info from settings.py
# 4. load parquet data into Spark DataFrame
# 5. add pickup date partition columns
# 6. write data to Bronze Delta table
# 7. one problem has been noticed, the schema evolution, the col names can
# can be changed over time and need to be handeled


import logging
import settings
import os
import json
from datetime import datetime
from pyspark.sql.functions import to_timestamp, year, month, dayofmonth


# TODO: FIX SCHEMA EVOLUTION PROBLEM

# config for logger
logger = logging.getLogger(__name__)
logging.basicConfig(filename=settings.LOG_FILE, 
                    encoding='utf-8', 
                    level=logging.DEBUG,     
                    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')
# function to load data into memroy
def load_data(spark, path):
    """
        we should do a try catch here, open the file, 
        if its not there we stop the pipline and put 
        in logs tha the file is not there.

        if the file is there we should handle a logic of the processed
        files and if the file is processed, we stop the pipline 
        and log that that file is already passed.
    """
    if not os.path.exists(path):
        logger.error(f"File not found: {path}. Stopping pipeline.")
        return None

    processed_files_path = settings.PROCESSED_FILES_FILE
    processed_files = {}

    if os.path.exists(processed_files_path):
        try:
            with open(processed_files_path, 'r') as f:
                processed_files = json.load(f)
        except json.JSONDecodeError:
            logger.warning(f"Could not parse {processed_files_path}, assuming no files processed yet.")

    filename = os.path.basename(path)

    if filename in processed_files and processed_files[filename].get("status") == "success":
        logger.info(f"File {filename} is already processed. Stopping pipeline.")
        return None

    logger.info(f"Loading data from {path}...")
    try:
        df = spark.read.parquet(path)
        logger.info(f"Successfully loaded {path} into memory.")
        return df
    except Exception as e:
        logger.error(f"Failed to read parquet file {path}: {e}")
        return None

def split_data(df):
    """
    Add year, month and day columns based on pickup datetime.
    """

    if df is None:
        return None

    pickup_col = "Trip_Pickup_DateTime"

    logger.info(
        f"Creating partition columns using {pickup_col}"
    )

    df = df.withColumn(
        pickup_col,
        to_timestamp(pickup_col)
    )

    df = df.withColumn(
        "year",
        year(pickup_col)
    )

    df = df.withColumn(
        "month",
        month(pickup_col)
    )

    df = df.withColumn(
        "day",
        dayofmonth(pickup_col)
    )

    return df

def write_to_bronze(df):
    """
    Write the DataFrame to the Bronze Delta table.
    """

    logger.info(
        f"Writing data to Bronze Delta table: "
        f"{settings.BRONZE_PATH}"
    )

    try:
        (
            df.write
            .format("delta")
            .mode("append")
            .partitionBy("year", "month")
            .save(settings.BRONZE_PATH)
        )

        logger.info(
            "Successfully written data to Bronze Delta table."
        )

    except Exception as e:
        logger.error(
            f"Failed to write to Bronze Delta table: {e}"
        )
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
        json.dump(
            processed_files,
            f,
            indent=4
        )

    logger.info(
        f"Marked {filename} as processed."
    )

def extract(spark):
    """
    Extract source Parquet files and write them
    to the Bronze Delta table.
    """

    taxidata_dir = settings.TAXIDATA_DIR

    if not os.path.exists(taxidata_dir):
        logger.error(
            f"Data directory {taxidata_dir} not found."
        )
        return

    for filename in os.listdir(taxidata_dir):

        if not filename.endswith(".parquet"):
            continue

        filepath = os.path.join(
            taxidata_dir,
            filename
        )

        logger.info(
            f"Processing {filepath}"
        )

        # Read source data
        df = load_data(
            spark,
            filepath
        )

        if df is None:
            continue

        # Create partition columns
        df = split_data(df)

        # Write to Bronze Delta
        write_to_bronze(df)

        # Mark source file as processed
        mark_as_processed(filename)

