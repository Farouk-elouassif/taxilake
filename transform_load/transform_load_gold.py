"""
    The script responsible for:
        - Loading trips and entities data from the Silver layer
        - Generating surrogate keys (IDs) for the dimension entities
        - Updating the fact table by replacing natural keys with the new IDs
        - Finalizing the Star Schema (fact_trips, dim_payment_type, dim_vendors, dim_rate_code)
        - Creating business-level aggregates
"""

import pandas as pd
import settings
import os 
import logging
import json

logger = logging.getLogger(__name__)
logging.basicConfig(filename=settings.LOG_FILE, 
                    encoding='utf-8', 
                    level=logging.DEBUG,     
                    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')

# TODO: keep the after "," numbers to 2

def load_silver_data():
    """
        - function to load the silver data
        - implements a processed files tracker to not reprocess files.
        - load the files into pandas data frames
    """
    silver_path = getattr(settings, 'SILVER_PATH', '../lakehouse/silver')
    if not os.path.exists(silver_path):
        logger.error(f"Silver path does not exist: {silver_path}")
        return None, None, []
        
    processed_files_path = getattr(settings, 'GOLD_PROCESSED_FILES_FILE', 'logs/gold_processed_files.json')
    processed_files = {}
    if os.path.exists(processed_files_path):
        try:
            with open(processed_files_path, 'r') as f:
                processed_files = json.load(f)
        except json.JSONDecodeError:
            pass
            
    # Check for new fact files
    unhandled_files = []
    fact_dir = os.path.join(silver_path, "fact_trips")
    if os.path.exists(fact_dir):
        for root, dirs, files in os.walk(fact_dir):
            for file in files:
                if file.endswith(".parquet"):
                    rel_path = os.path.relpath(os.path.join(root, file), silver_path)
                    if rel_path not in processed_files or processed_files[rel_path].get("status") != "success":
                        unhandled_files.append(os.path.join(root, file))
                        
    if not unhandled_files:
        logger.info("No new Silver fact files found to process.")
        return None, None, []
        
    logger.info(f"Found {len(unhandled_files)} new Silver fact files to load.")
    try:
        fact_df = pd.read_parquet(unhandled_files, engine='pyarrow')
    except Exception as e:
        logger.error(f"Failed to load fact data from Silver layer: {e}")
        return None, None, []
        
    # Always load full dimensions to map keys correctly for the new facts
    entities_dict = {}
    for entity in ['vendors', 'rate_codes', 'payment_types']:
        dim_dir = os.path.join(silver_path, f"dim_{entity}")
        if os.path.exists(dim_dir):
            try:
                entities_dict[entity] = pd.read_parquet(dim_dir, engine='pyarrow')
            except Exception as e:
                logger.error(f"Failed to load dim_{entity} from Silver: {e}")
                
    logger.info(f"Successfully loaded {len(entities_dict)} dimensions.")
    return fact_df, entities_dict, unhandled_files

def generate_surrogate_keys(entities_dict):
    """
        - function to add surrogate keys (auto-incrementing IDs) to the entities
        - takes in consideration the already existing entities and adds to new ones
        - increments the ids
    """
    logger.info("Generating surrogate keys for dimensions...")
    for entity_name, df in entities_dict.items():
        if df.empty:
            continue
        # Drop the plural 's' for the column name (e.g., vendors -> vendor_sk)
        sk_col = f"{entity_name[:-1]}_sk" if entity_name.endswith('s') else f"{entity_name}_sk"
        df[sk_col] = range(1, len(df) + 1)
        entities_dict[entity_name] = df
        
    return entities_dict

def update_fact_with_ids(fact_df, entities_dict):
    """
        function to replace the natural keys with surrogate IDs in the fact table 
    """
    logger.info("Updating fact table with surrogate keys...")
    
    # 1. Map Vendors
    if 'vendors' in entities_dict and not entities_dict['vendors'].empty and 'vendor_name' in fact_df.columns:
        fact_df = fact_df.merge(entities_dict['vendors'][['vendor_name', 'vendor_sk']], on='vendor_name', how='left')
        fact_df = fact_df.drop(columns=['vendor_name'])
        
    # 2. Map Rate Codes
    if 'rate_codes' in entities_dict and not entities_dict['rate_codes'].empty and 'rate_code' in fact_df.columns:
        fact_df = fact_df.merge(entities_dict['rate_codes'][['rate_code', 'rate_code_sk']], on='rate_code', how='left')
        fact_df = fact_df.drop(columns=['rate_code'])
        
    # 3. Map Payment Types
    if 'payment_types' in entities_dict and not entities_dict['payment_types'].empty and 'payment_type' in fact_df.columns:
        fact_df = fact_df.merge(entities_dict['payment_types'][['payment_type', 'payment_type_sk']], on='payment_type', how='left')
        fact_df = fact_df.drop(columns=['payment_type'])
        
    return fact_df

def create_business_aggregates(fact_df):
    """
        function to calculate business-level aggregations 
        (e.g., revenue, trip counts, avg duration by day/hour/zone).
    """
    logger.info("Creating business aggregations...")
    aggregates = {}
    
    if fact_df.empty:
        return aggregates
        
    if 'pickup_datetime' in fact_df.columns and 'fare_amount' in fact_df.columns:
        # Create a daily aggregate table
        fact_df['pickup_date'] = fact_df['pickup_datetime'].dt.date
        
        daily_agg = fact_df.groupby('pickup_date').agg(
            total_trips=('pickup_datetime', 'count'),
            total_revenue=('fare_amount', 'sum')
        ).reset_index()
        
        aggregates['daily_revenue_and_trips'] = daily_agg
        
        # Cleanup temporary column from fact table
        fact_df = fact_df.drop(columns=['pickup_date'])
        
    return aggregates

def save_to_gold(fact_df, entities_dict, aggregates_dict):
    """
        function to persist the finalized Star Schema and business aggregates 
        into the Gold layer.
    """
    gold_path = getattr(settings, 'GOLD_PATH', '../lakehouse/gold')
    os.makedirs(gold_path, exist_ok=True)
    
    logger.info("Saving Star Schema and Aggregates to Gold layer...")
    
    # Save Star Schema (Fact)
    if fact_df is not None and not fact_df.empty:
        fact_path = os.path.join(gold_path, "star_schema", "fact_trips")
        os.makedirs(fact_path, exist_ok=True)
        fact_df.to_parquet(os.path.join(fact_path, "trips_data.parquet"), engine='pyarrow', index=False)
        
    # Save Star Schema (Dimensions)
    for entity_name, df in entities_dict.items():
        if not df.empty:
            dim_path = os.path.join(gold_path, "star_schema", f"dim_{entity_name}")
            os.makedirs(dim_path, exist_ok=True)
            df.to_parquet(os.path.join(dim_path, f"{entity_name}_data.parquet"), engine='pyarrow', index=False)
            
    # Save Aggregates
    for agg_name, df in aggregates_dict.items():
        if not df.empty:
            agg_path = os.path.join(gold_path, "business_aggregates", agg_name)
            os.makedirs(agg_path, exist_ok=True)
            df.to_parquet(os.path.join(agg_path, f"{agg_name}.parquet"), engine='pyarrow', index=False)
            
    logger.info("Successfully saved data to Gold layer.")

def transform_gold():
    """
        Main orchestration function to build the Star Schema and Aggregates.
    """
    df, entities, loaded_files = load_silver_data()
    if df is None or df.empty:
        logger.info("No data to transform. Exiting Gold transformation.")
        return
        
    entities = generate_surrogate_keys(entities)
    df = update_fact_with_ids(df, entities)
    aggregates = create_business_aggregates(df)
    
    save_to_gold(df, entities, aggregates)
    
    # Mark files as successfully processed
    processed_files_path = getattr(settings, 'GOLD_PROCESSED_FILES_FILE', 'logs/gold_processed_files.json')
    processed_files = {}
    if os.path.exists(processed_files_path):
        try:
            with open(processed_files_path, 'r') as f:
                processed_files = json.load(f)
        except json.JSONDecodeError:
            pass
            
    from datetime import datetime
    for file in loaded_files:
        rel_path = os.path.relpath(file, getattr(settings, 'SILVER_PATH', '../lakehouse/silver'))
        processed_files[rel_path] = {
            "status": "success",
            "processed_at": datetime.now().isoformat()
        }
        
    with open(processed_files_path, 'w') as f:
        json.dump(processed_files, f, indent=4)
        
    logger.info("Gold transformation complete and state tracker updated.")

