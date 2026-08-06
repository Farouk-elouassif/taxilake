"""
    this script is the responsable for transforming and loading data 
    to silver layer, it includes:
        - extracting diffrent entities from the data
        - cleaning data from duplicates, NaN, Null values etc
        - prepare data for the buiness aggregations in gold
"""

# 1. import libraries and bronze data
# 2. run the extract script
# 2. clean data
# 3. extract diffrent entities (vendors, rate_codes, payemnt_types)
# 4. for each entity augment data by adding desc etc

import pandas as pd
import os
import logging
import settings

logger = logging.getLogger(__name__)

def load_bronze_data():
    """
        Load the raw parquet data from the Bronze layer into a Pandas DataFrame.
        This function should scan the bronze directory for files to process.
    """
    pass

def clean_data(df):
    """
        Clean the raw data:
        - Drop duplicates
        - Handle NaN and Null values
        - Standardize column names (schema evolution)
        - Remove invalid trips (e.g., negative fares, zero passengers)
    """
    pass

def extract_entities(df):
    """
        Extract different entities from the main dataset to prepare for modeling.
        Entities include:
        - Vendors
        - Rate Codes
        - Payment Types
        
        Returns dictionaries or separate DataFrames for these entities.
    """
    pass

def augment_entities(entities):
    """
        For each extracted entity, augment the data by adding descriptive columns.
        (e.g., mapping VendorID 1 to 'Creative Mobile Technologies', PaymentType 1 to 'Credit Card').
    """
    pass

def save_to_silver(fact_df, entities_dict):
    """
        Save the cleaned fact table and the augmented dimension tables 
        into the Silver layer.
    """
    pass

def transform_silver():
    """
        The main orchestration function for the Silver layer.
        1. Load bronze data
        2. Clean data
        3. Extract entities
        4. Augment entities
        5. Save everything to the silver layer
    """
    pass
