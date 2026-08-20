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

import pandas as pd
import os
import logging
import settings
import json

logger = logging.getLogger(__name__)
logging.basicConfig(filename=settings.LOG_FILE, 
                    encoding='utf-8', 
                    level=logging.DEBUG,     
                    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')
# NOTE: KEEP IN MIND SCD 1 AND 2
# NOTE: rate_code is empty but we keep it as entitiy for future months datasets
# NOTE: IN THE ENTITEIS THERE IS OVERWRITE INSTEAD OF MERGE
def load_bronze_data():
    """
        Load the raw parquet data from the Bronze layer into a Pandas DataFrame.
        This function should scan the bronze directory for files to process.
        Returns a tuple: (DataFrame, list_of_loaded_files).
    """
    bronze_path = settings.BRONZE_PATH
    if not os.path.exists(bronze_path):
        logger.error(f"Bronze layer path does not exist: {bronze_path}")
        return None, []
        
    processed_files_path = settings.SILVER_PROCESSED_FILES_FILE
    processed_files = {}
    if os.path.exists(processed_files_path):
        try:
            with open(processed_files_path, 'r') as f:
                processed_files = json.load(f)
        except json.JSONDecodeError:
            pass

    unhandled_files = []
    # Walk the directory tree to find all parquet files
    for root, dirs, files in os.walk(bronze_path):
        for file in files:
            if file.endswith(".parquet"):
                # Use a relative path from the bronze_path as the unique identifier
                rel_path = os.path.relpath(os.path.join(root, file), bronze_path)
                if rel_path not in processed_files or processed_files[rel_path].get("status") != "success":
                    unhandled_files.append(os.path.join(root, file))
                    
    if not unhandled_files:
        logger.info("No new Bronze files found to process.")
        return None, []
        
    logger.info(f"Found {len(unhandled_files)} new Bronze files to load.")
    try:
        # pd.read_parquet accepts a list of file paths natively!
        df = pd.read_parquet(unhandled_files, engine='pyarrow')
        logger.info(f"Successfully loaded Bronze data. Shape: {df.shape}")
        return df, unhandled_files
    except Exception as e:
        logger.error(f"Failed to load data from Bronze layer: {e}")
        return None, []

def clean_data(df):
    """
        Clean the raw data:
        - 1. Standardize column names (lowercase, replace spaces with underscores)
        - 2. Map schema variations to uniform names (e.g., tpep_pickup_datetime to pickup_datetime)
        - 3. Drop all duplicate rows
        - 4. Fill NaN/Null values in numeric columns with the column mean
        - 5. Remove trips with negative fare_amount
        - 6. Remove trips with zero passenger_count
        - 7. Ensure pickup_datetime is strictly less than dropoff_datetime
    """
    if df is None or df.empty:
        return df

    logger.info("Starting data cleaning process...")
    initial_shape = df.shape
    
    # 1. Standardize column names (lowercase, strip whitespace, replace spaces with underscores)
    df.columns = [str(col).strip().lower().replace(" ", "_") for col in df.columns]
    
    # Map common variations to a standard schema
    rename_map = {
        'tpep_pickup_datetime': 'pickup_datetime',
        'lpep_pickup_datetime': 'pickup_datetime',
        'trip_pickup_datetime': 'pickup_datetime',
        'tpep_dropoff_datetime': 'dropoff_datetime',
        'lpep_dropoff_datetime': 'dropoff_datetime',
        'trip_dropoff_datetime': 'dropoff_datetime'
    }
    df = df.rename(columns=rename_map)

    # 2. Drop duplicates
    df = df.drop_duplicates()
    logger.info(f"Dropped {initial_shape[0] - len(df)} duplicate rows.")

    # 3. Replace NaN values with the mean for numeric columns
    numeric_cols = df.select_dtypes(include=['number']).columns
    for col in numeric_cols:
        if df[col].isnull().any():
            mean_val = df[col].mean()
            df[col] = df[col].fillna(mean_val)
            
    # 4. Remove obvious invalid trips
    if 'fare_amount' in df.columns:
        df = df[df['fare_amount'] >= 0]
    if 'passenger_count' in df.columns:
        df = df[df['passenger_count'] > 0]
        
    # 5. Ensure pickup time is strictly before dropoff time
    if 'pickup_datetime' in df.columns and 'dropoff_datetime' in df.columns:
        # Convert to datetime if they aren't already
        df['pickup_datetime'] = pd.to_datetime(df['pickup_datetime'])
        df['dropoff_datetime'] = pd.to_datetime(df['dropoff_datetime'])
        df = df[df['pickup_datetime'] < df['dropoff_datetime']]
    # TODO: SEARCH THE SOURCE OF THE if in 'payemnt_types' problem, why does it not work?   
    # 6. Standardize payment method strings (e.g., 'CASH', 'Cash' -> 'CASH')
    df['payment_type'] = df['payment_type'].str.strip().str.lower()
    logger.info(f"Finished data cleaning. Shape changed from {initial_shape} to {df.shape}.")
    return df

def extract_entities(df):
    """
        Extract different entities from the main dataset to prepare for modeling.
        Entities include:
        - Vendors
        - Rate Codes
        - Payment Types
        
        Returns a dictionary of separate DataFrames for these entities.
    """
    logger.info("Extracting entities for dimensional modeling...")
    entities = {}
    
    if 'vendor_name' in df.columns.str.lower():
        entities['vendors'] = df[['vendor_name']].drop_duplicates().reset_index(drop=True)
        
    if 'rate_code' in df.columns.str.lower():
        entities['rate_codes'] = df[['rate_code']].drop_duplicates().reset_index(drop=True)
        
    if 'payment_type' in df.columns.str.lower():
        entities['payment_types'] = df[['payment_type']].drop_duplicates().reset_index(drop=True)
        
    logger.info(f"Extracted {len(entities)} entities.")
    return entities

def augment_entities(entities):
    """
        For each extracted entity, augment the data by adding descriptive columns.
    """
    logger.info("Augmenting dimension entities with descriptions...")
    
    if 'vendors' in entities:
        vendor_map = {
            'VTS': 'Vehicle Tracking System',
            'DDS': 'Digital Dispatch System',
            'CMT': 'Creative Mobile Technologies',
            '1': 'Creative Mobile Technologies', # Backwards compatibility if numeric
            '2': 'Vehicle Tracking System'
        }
        df_v = entities['vendors']
        # Map vendor names (ensure type is string for the map)
        df_v['vendor_desc'] = df_v['vendor_name'].astype(str).map(vendor_map).fillna('Unknown Vendor')
        entities['vendors'] = df_v
        
    if 'payment_types' in entities:
        df_p = entities['payment_types']
        # Add currency/devise column
        df_p['devise'] = 'USD'
        entities['payment_types'] = df_p
        
    logger.info("Successfully augmented entities.")
    return entities

def save_to_silver(fact_df, entities_dict):
    """
        Save the cleaned fact table and the augmented dimension tables 
        into the Silver layer. Uses Append for facts and Merge for dimensions.
    """
    import time
    silver_path = getattr(settings, 'SILVER_PATH', '../lakehouse/silver')
    os.makedirs(silver_path, exist_ok=True)
    
    logger.info("Saving Fact and Dimension tables to Silver layer...")
    
    # 1. Save the Fact Table (Append by creating a new partitioned file)
    if fact_df is not None and not fact_df.empty:
        fact_path = os.path.join(silver_path, "fact_trips")
        os.makedirs(fact_path, exist_ok=True)
        timestamp = int(time.time())
        fact_file = os.path.join(fact_path, f"trips_data_{timestamp}.parquet")
        fact_df.to_parquet(fact_file, engine='pyarrow', index=False)
        logger.info(f"Saved Fact table partition to {fact_file}")
        
    # 2. Save the Dimension Tables (Merge with existing to preserve history)
    for entity_name, entity_df in entities_dict.items():
        if not entity_df.empty:
            dim_path = os.path.join(silver_path, f"dim_{entity_name}")
            os.makedirs(dim_path, exist_ok=True)
            dim_file = os.path.join(dim_path, f"{entity_name}_data.parquet")
            
            if os.path.exists(dim_file):
                old_df = pd.read_parquet(dim_file, engine='pyarrow')
                # Concat and drop duplicates based strictly on the natural key
                merged_df = pd.concat([old_df, entity_df]).drop_duplicates(subset=[entity_df.columns[0]], keep='first').reset_index(drop=True)
            else:
                merged_df = entity_df
                
            merged_df.to_parquet(dim_file, engine='pyarrow', index=False)
            logger.info(f"Saved merged Dimension table {entity_name} to {dim_file}")
            
    logger.info("Successfully saved all tables to the Silver layer.")

def transform_silver():
    """
        The main orchestration function for the Silver layer.
        1. Load bronze data
        2. Clean data
        3. Extract entities
        4. Augment entities
        5. Save everything to the silver layer
        6. Update the processed files state tracker
    """
    df, loaded_files = load_bronze_data()
    if df is None or df.empty:
        logger.info("No data to transform. Exiting silver transformation.")
        return
        
    df = clean_data(df)
    
    entities = extract_entities(df)
    entities = augment_entities(entities)
    
    save_to_silver(df, entities)
    
    # Mark files as successfully processed
    processed_files_path = settings.SILVER_PROCESSED_FILES_FILE
    processed_files = {}
    if os.path.exists(processed_files_path):
        try:
            with open(processed_files_path, 'r') as f:
                processed_files = json.load(f)
        except json.JSONDecodeError:
            pass
            
    from datetime import datetime
    for file in loaded_files:
        # Use relative path as the key, consistent with load_bronze_data
        rel_path = os.path.relpath(file, settings.BRONZE_PATH)
        processed_files[rel_path] = {
            "status": "success",
            "processed_at": datetime.now().isoformat()
        }
        
    with open(processed_files_path, 'w') as f:
        json.dump(processed_files, f, indent=4)
        
    logger.info("Silver transformation complete and state tracker updated.")

