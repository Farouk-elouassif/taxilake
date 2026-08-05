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

import pandas as pd
import logging
import settings
import os
import json

# config for logger
logger = logging.getLogger(__name__)
logging.basicConfig(filename=settings.LOG_FILE, encoding='utf-8', level=logging.DEBUG)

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

    processed_files_path = settings.PROCESSED_FILES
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
        df = pd.read_parquet(path)
        logger.info(f"Successfully loaded {path} into memory.")
        return df
    except Exception as e:
        logger.error(f"Failed to read parquet file {path}: {e}")
        return None

def split_data():
    """
        we should get the data frame from the load_data function
        split the data by the pickup date
    """
    pass

def extract():
    """
        this is the orchestration function
    """
    pass

