""" 
    this script is desing for the extract part
    of the data pipline.
"""

# 1. import used libraries
# 2. setup logger: DEBUG | INGO | WARNING | ERROR | CRITICAL (used for important situations)
# 3. get paths and info from settings.py
# 4. load parquet data into pandas dataframe (memory) - 
    # problem: as data grows, becomes harder to handel data.
    # solution: after migration to cloud (and locally we should think spark)
# 5. split data by pickup date
    # problem: may introcude some data to go into diffrent month (after 12am pickups)
# 6. load data into bronze with format bronze/year=/month=/day=
# 7. one problem has been noticed, the schema evolution, the col names can
# can be changed over time and need to be handeled

import pandas as pd
import logging
import settings
import os
import json
import pyarrow
import pyarrow.parquet as pq

# TODO: FIX SCHEMA EVOLUTION PROBLEM
# NOTE: Pc crashed after running theh script due to RAM 
# NOTE: Working with a chunk of 10 000 lines due to Ram problems as current solution
# TODO: FIX THE RAM PROBLEM 
# TODO: MIGRATE STORAGE AND DATA SOURCE INTO S3 (LOCALSTACK)

# config for logger
logger = logging.getLogger(__name__)
logging.basicConfig(filename=settings.LOG_FILE, 
                    encoding='utf-8', 
                    level=logging.DEBUG,     
                    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')
# function to load data into memroy
def load_data(path):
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
        parquet_file = pq.ParquetFile(path)
        df = next(parquet_file.iter_batches(batch_size=10000)).to_pandas()
        logger.info(f"Successfully loaded {path} into memory.")
        return df
    except Exception as e:
        logger.error(f"Failed to read parquet file {path}: {e}")
        return None

def split_data(df):
    """
        we should get the data frame from the load_data function
        split the data by the pickup date
    """
    if df is None or df.empty:
        return df
    
    pickup_col = "Trip_Pickup_DateTime"
    logger.info(f"Splitting data using pickup column: {pickup_col}")
    
    # Ensure it is datetime
    df[pickup_col] = pd.to_datetime(df[pickup_col])
    
    # Create partitioning columns
    df['year'] = df[pickup_col].dt.year
    df['month'] = df[pickup_col].dt.month
    df['day'] = df[pickup_col].dt.day
    
    return df

def extract():
    """
        this is the orchestration function
    """
    taxidata_dir = settings.TAXIDATA_DIR
    if not os.path.exists(taxidata_dir):
        logger.error(f"Data directory {taxidata_dir} not found.")
        return

    import re

    for filename in os.listdir(taxidata_dir):
        if not filename.endswith(".parquet"):
            continue

        filepath = os.path.join(taxidata_dir, filename)
        logger.info(f"Processing {filepath}")
        
        df = load_data(filepath)
        if df is None:
            continue

        # Extract year and month from filename (e.g., yellow_tripdata_2009-01.parquet)
        match = re.search(r'(\d{4})-(\d{2})', filename)
        if not match:
            logger.error(f"Could not extract year/month from {filename}. Skipping.")
            continue
            
        year, month = match.groups()
            
        # Create partitioned directory path based on filename's month
        partition_dir = os.path.join(settings.BRONZE_PATH, f"year={year}", f"month={month}")
        os.makedirs(partition_dir, exist_ok=True)
        
        # Determine the next part number
        existing_parts = [f for f in os.listdir(partition_dir) if f.startswith("part-") and f.endswith(".parquet")]
        next_part_num = len(existing_parts) + 1
        new_filename = f"part-{next_part_num:04d}.parquet"
        
        output_filepath = os.path.join(partition_dir, new_filename)
        
        logger.info(f"Saving data to {output_filepath} (partitioned by file month)...")
        try:
            df.to_parquet(
                output_filepath, 
                engine='pyarrow',
                index=False
            )
            logger.info(f"Successfully saved {filename} as {new_filename} to Bronze layer.")
        except Exception as e:
            logger.error(f"Failed to save {filename} to Bronze layer: {e}")
            continue

        # Update processed_files.json
        processed_files_path = settings.PROCESSED_FILES_FILE
        
        processed_files = {}
        if os.path.exists(processed_files_path):
            with open(processed_files_path, 'r') as f:
                try:
                    processed_files = json.load(f)
                except json.JSONDecodeError:
                    pass
                    
        from datetime import datetime
        processed_files[filename] = {
            "status": "success",
            "processed_at": datetime.now().isoformat()
        }
        
        with open(processed_files_path, 'w') as f:
            json.dump(processed_files, f, indent=4)
            
        logger.info(f"Marked {filename} as processed.")

