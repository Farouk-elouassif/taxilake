import os

# Dynamically resolve directories
# __file__ is settings.py. Its directory is the 'etl' folder (or /app inside Docker).
ETL_DIR = os.path.dirname(os.path.abspath(__file__))

# If we are running inside the Docker container, ETL_DIR is '/app'.
# In Docker, we mounted the data and lakehouse directly into '/app'.
# Otherwise, we are local, and the data is one level up (parent of ETL_DIR).
if ETL_DIR == "/app":
    BASE_DIR = "/app"
else:
    BASE_DIR = os.path.dirname(ETL_DIR)

# Ensure the logs directory actually exists
LOGS_DIR = os.path.join(ETL_DIR, "logs")
try:
    os.makedirs(LOGS_DIR, exist_ok=True)
except PermissionError:
    pass # In Docker, it might already exist via mounts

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
SILVER_WATERMARK_FILE = os.path.join(LOGS_DIR, 'silver_watermark.json')