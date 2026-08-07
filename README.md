# NYC TLC Lakehouse ETL Pipeline

## Project Overview

This project implements a robust ELT (Extract, Load, Transform) data pipeline for the NYC TLC (Taxi and Limousine Commission) dataset. The system is designed around a modern Lakehouse architecture, utilizing the Medallion pattern (Bronze, Silver, Gold). 

While the ultimate target infrastructure is a cloud-based AWS Lakehouse ecosystem (utilizing S3, Apache Iceberg, AWS Glue, and Amazon Athena), this repository contains a comprehensive local Python-based implementation. This local environment serves to prototype the core data engineering logic, mitigate known data anomalies, and construct the dimensional schema using Pandas and local Parquet file storage prior to cloud migration.

## Architectural Strategy: Medallion Lakehouse

The pipeline processes data through three distinct layers, ensuring a strict separation of concerns from raw ingestion to business-ready aggregates.

### 1. Bronze Layer (Raw Data)
The extraction phase operates strictly on an ELT paradigm. Raw parquet files are ingested from the source and immediately landed into the Bronze storage layer without data modification.
- Storage Format: Data is stored as Parquet files.
- Physical Partitioning: Files are organized into directories based on the year and month of the dataset. Output files are named sequentially (e.g., part-0001.parquet) to mimic distributed processing systems.
- Integrity: No data cleaning occurs here. Absolute fidelity to the source is maintained.

### 2. Silver Layer (Cleaned and Modeled)
The Silver transformation phase reads the raw Bronze data and applies rigorous data quality, schema enforcement, and modeling rules.
- Schema Standardization: Resolves schema evolution issues by standardizing column names across different historical datasets and taxi types (Yellow, Green, FHV).
- Data Cleaning: Drops duplicate records, handles missing/NaN values by imputing column means, and filters out mathematically invalid records (e.g., negative fares, zero passengers, or drop-off times that precede pick-up times).
- Dimensional Modeling: Extracts distinct entities (Vendors, Rate Codes, Payment Types) from the flat records to construct dedicated Dimension tables.
- Data Augmentation: Enriches the Dimension tables with human-readable descriptive text and standardizes string formatting.
- Output: The resulting Fact table (trips) and Dimension tables are persisted, forming a pristine Star Schema foundation.

### 3. Gold Layer (Business Aggregations)
The Gold layer consumes the clean Star Schema from the Silver layer to compute business-level aggregates. These tables represent the final, highly optimized data products intended for direct query access by analysts and BI dashboarding tools.

## Codebase Structure

- etl/extract/extract.py: Handles the ingestion of raw TLC data and partitioning into the Bronze layer.
- etl/transform_load/transform_load_silver.py: Orchestrates the cleaning, schema enforcement, dimensional extraction, and loading into the Silver layer.
- etl/settings.py: Centralized configuration managing file paths, directories, and state tracking files.
- etl/logs/: Contains JSON state trackers (e.g., processed_files.json) that maintain the state of the pipeline.

## Idempotency and State Management

To avoid unnecessarily reprocessing historical data, the pipeline implements incremental loading logic. JSON-based state trackers monitor exactly which files and partitions have successfully passed through each layer of the Medallion architecture. This state management ensures the pipeline remains fully idempotent, processing only new files and safely recovering from interruptions.
