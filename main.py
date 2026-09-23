import logging
import settings
import sys
from pyspark.sql import SparkSession

# Import the orchestrator functions from each layer
from extract.extract import extract
from transform_load.transform_load_silver import transform_silver
from transform_load.transform_load_gold import transform_gold

# Set up logging for the main pipeline execution
logger = logging.getLogger(__name__)
logging.basicConfig(
    filename=settings.LOG_FILE, 
    encoding='utf-8', 
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)

# spark = (
#     SparkSession.builder
#         .appName("Taxilake-ELT")

    
# )
# def main1():
#     """
#         Master orchestrator for the NYC TLC Lakehouse ETL pipeline.
#         Runs the Medallion architecture layers sequentially.
#     """
#     logger.info("Starting NYC TLC Lakehouse ETL Pipeline...")
    
#     try:
#         # Step 1: Ingest raw data into the Bronze layer
#         logger.info(">>> STEP 1/3: Running extraction to Bronze layer...")
#         extract()
        
#         # Step 2: Clean and model data into the Silver layer
#         logger.info(">>> STEP 2/3: Running transformation to Silver layer...")
#         transform_silver()
        
#         # Step 3: Build Star Schema and business aggregates in the Gold layer
#         logger.info(">>> STEP 3/3: Running aggregations to Gold layer...")
#         transform_gold()
        
#         logger.info("==================================================")
#         logger.info("ETL Pipeline completed successfully!")
#         logger.info("==================================================")
        
#     except Exception as e:
#         logger.critical(f"ETL Pipeline failed due to a critical error: {e}")




def main():
    if len(sys.argv) != 2:
        raise ValueError("Usage: python main.py [extract|silver|gold]")

    stage = sys.argv[1]

    if stage == "extract":
        logger.info(">>> Running extraction to Bronze layer...")
        extract()

    elif stage == "silver":
        logger.info(">>> Running transformation to Silver layer...")        
        transform_silver()

    elif stage == "gold":
        logger.info(">>> STEP 3/3: Running aggregations to Gold layer...")
        transform_gold()

    else:
        raise ValueError(f"Unknown stage: {stage}")



if __name__ == "__main__":
    main()
