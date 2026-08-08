import os

# Dynamically resolve the directories
# __file__ is settings.py. Its directory is the 'etl' folder.
ETL_DIR = os.path.dirname(os.path.abspath(__file__))

# The base project directory (taxilake) is the parent of the etl folder
BASE_DIR = os.path.dirname(ETL_DIR)

# Ensure the logs directory actually exists before the logger tries to write to it!
LOGS_DIR = os.path.join(ETL_DIR, "logs")
os.makedirs(LOGS_DIR, exist_ok=True)

# Logs and State Trackers
LOG_FILE = os.path.join(LOGS_DIR, "etl.log")
PROCESSED_FILES_FILE = os.path.join(LOGS_DIR, "processed_files.json")
SILVER_PROCESSED_FILES_FILE = os.path.join(LOGS_DIR, "silver_processed_files.json")
GOLD_PROCESSED_FILES_FILE = os.path.join(LOGS_DIR, "gold_processed_files.json")

# Data Paths
TAXIDATA_DIR = os.path.join(BASE_DIR, "taxidata")
BRONZE_PATH = os.path.join(BASE_DIR, "lakehouse", "bronze")
SILVER_PATH = os.path.join(BASE_DIR, "lakehouse", "silver")
GOLD_PATH = os.path.join(BASE_DIR, "lakehouse", "gold")