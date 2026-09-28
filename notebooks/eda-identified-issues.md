# NYC TLC Dataset EDA — Identified Issues & Data Quality Summary

**Scope:** Analysis performed on NYC Yellow Taxi dataset for January 2009 (`yellow_tripdata_2009-01.parquet`).  
**Dataset Scale:** 14,092,413 rows | 18 columns  
**Engine:** Apache PySpark  
**Artifact Source:** `etl/notebooks/eda.ipynb`

---

## 1. Executive Summary Table

| Issue Category | Specific Issue | Exact Count / Volume | % of Dataset | Severity | Downstream Impact |
|---|---|---|---|---|---|
| **Missing Values** | `Rate_Code` 100% NULL | 14,092,413 rows | 100.0% | Critical | Breaks dimensional joins (`dim_rate_codes`) and schema validation. |
| **Missing Values** | `mta_tax` 100% NULL | 14,092,413 rows | 100.0% | High | Tax field absent in historical data (introduced later by TLC). |
| **Missing Values** | `store_and_forward` nearly 100% NULL | 14,091,189 rows | 99.991% | Medium | Unusable for feature engineering without explicit default masking. |
| **Temporal Logic** | Inverted Timestamps (Dropoff < Pickup) | 175,082 trips | 1.242% | Critical | Produces negative durations (down to -1,439 minutes); corrupts metrics. |
| **Temporal Logic** | Runaway Durations | Max: 60,554.8 min (~42 days) | Outlier records | High | Skews average trip duration in Gold KPIs. |
| **Temporal Logic** | Cross-Month Dropoffs | Max dropoff: `2009-03-09 21:40:20` | Boundary records | Medium | Crosses into subsequent months; requires boundary partitioning. |
| **Physical Logic** | Zero-Distance Trips | 115,926 trips | 0.823% | High | Trips with 0.0 miles yet incurring standard fares ($2.50+). |
| **Physical Logic** | Zero / Non-Positive Passengers | 718 trips | 0.005% | Medium | Empty taxis recording active fares. |
| **Physical Logic** | Impossible Passenger Count | Max: 113 passengers | Outlier records | Medium | Impossible capacity for standard medallion cabs. |
| **Spatial Coordinates** | Extreme GPS Coordinates (Out of Bounds) | Min/Max: Lon [-784.3, 3555.9], Lat [-7.3, 1809.9] | Outlier records | High | Massive coordinate glitches outside valid NYC bounding box. |
| **Categorical** | `Payment_Type` Casing Fragmentation | `CASH` vs `Cash`, `Credit` vs `CREDIT` | ~14M rows affected | High | Creates duplicate categories in `dim_payment_types`. |
| **Duplicates** | Exact Duplicate Rows | 31 rows | 0.0002% | Low | Minor row duplication across all 18 attributes. |
| **Schema & Typing** | Timestamps stored as String | 2 columns (`Trip_Pickup_DateTime`, `Trip_Dropoff_DateTime`) | 100.0% | High | Prevents native temporal queries without explicit casting. |
| **Schema & Typing** | Inconsistent Column Casing | Mixed snake_case, PascalCase, and lower_case | 18 columns | Medium | Causes case-sensitivity issues across query engines. |

---

## 2. Detailed Findings

### 2.1 Schema, Data Types & Naming Conventions
- **String Timestamps:** Both `Trip_Pickup_DateTime` and `Trip_Dropoff_DateTime` are loaded as string types (`yyyy-MM-dd HH:mm:ss`) rather than native Spark `TimestampType`.
- **Inconsistent Casing:** Column naming lacks standardization:
  - PascalCase / CamelCase: `Trip_Pickup_DateTime`, `Trip_Dropoff_DateTime`, `Passenger_Count`, `Trip_Distance`, `Start_Lon`, `Start_Lat`, `Rate_Code`, `End_Lon`, `End_Lat`, `Payment_Type`, `Fare_Amt`, `Tip_Amt`, `Tolls_Amt`, `Total_Amt`
  - lower_case / snake_case: `vendor_name`, `store_and_forward`, `surcharge`, `mta_tax`
- **Legacy Column Names:** Financial metrics use abbreviated suffixes (`Fare_Amt`, `Tip_Amt`, `Total_Amt`) rather than the modernized TLC standard names (`fare_amount`, `tip_amount`, `total_amount`).

### 2.2 Missing Data & Completeness
- **100% Unpopulated Columns:**
  - `Rate_Code`: All 14,092,413 rows are `NULL`. Any strict inner join on `rate_code` in the Silver layer will drop 100% of trips for this month.
  - `mta_tax`: All 14,092,413 rows are `NULL`. The MTA tax was instituted later in historical TLC records.
- **Sparsely Populated Columns:**
  - `store_and_forward`: 14,091,189 rows (99.991%) are `NULL`. Only 1,224 rows contain values (`0.0`: 1,212 rows; `1.0`: 12 rows).
- **Fully Populated Columns (0 Nulls):**
  - `vendor_name`, timestamps, passenger count, distance, coordinates, payment type, and all fare components contain 0 nulls.
- **Deduplication:**
  - Exactly 31 duplicate rows were identified (0.0002% of the dataset).

### 2.3 Temporal Inconsistencies & Durations
- **Inverted Timestamps:** 
  - **175,082 trips (1.242%)** record a `Trip_Dropoff_DateTime` that occurred strictly *before* `Trip_Pickup_DateTime`.
- **Duration Anomalies:**
  - Minimum trip duration: **-1,439.0 minutes** (~ -24 hours).
  - Maximum trip duration: **60,554.8 minutes** (~ 42 days).
  - Median trip duration: **9.0 minutes** (25th percentile: 5.05 min; 75th percentile: 14.0 min).
  - Average trip duration: **11.57 minutes**.
- **Timestamp Ranges:**
  - Pickups span strictly within January: `2009-01-01 00:00:00` to `2009-01-31 23:59:59`.
  - Dropoffs extend well into March: `2009-01-01 00:00:00` to `2009-03-09 21:40:20`.

### 2.4 Physical & Operational Impossibilities
- **Passenger Count:**
  - Minimum: 0 passengers. Exactly **718 trips** recorded 0 passengers with billed fares.
  - Maximum: **113 passengers** recorded for a single taxi ride.
  - Average: 1.70 passengers (standard deviation: 1.26).
- **Trip Distance:**
  - Minimum: **0.0 miles**. Exactly **115,926 trips (0.823%)** recorded 0.0 distance while still billing a fare (likely cancellation, driver wait-time, or meter errors).
  - Maximum: **50.0 miles**.
  - Average: 2.56 miles (25th percentile: 0.95 miles; Median: 1.64 miles; 75th percentile: 2.88 miles).
  - Negative distances: **0 records** (no negative trip distances detected).

### 2.5 Spatial & Geographic Coordinates
- Valid New York City coordinates roughly fall within:
  - **Longitude:** -74.26 to -73.70
  - **Latitude:** 40.49 to 40.92
- **Observed Coordinates in Dataset:**
  - `Start_Lon`: min `-775.45`, max `3,555.91` (severe GPS sensor errors).
  - `Start_Lat`: min `-7.34`, max `935.53`.
  - `End_Lon`: min `-784.30`, max `0.10`.
  - `End_Lat`: min `-7.34`, max `1,809.96`.
  - Numerous coordinates sit at `0.0, 0.0` or represent corrupted floating-point sensor noise.

### 2.6 Categorical Values & Dimensional Cardinality
- **Payment Types (`Payment_Type`):**
  - Values are fragmented by letter casing:
    - `CASH`: 6,024,471 (42.75%)
    - `Cash`: 4,995,101 (35.45%)
    - `Credit`: 2,865,982 (20.34%)
    - `CREDIT`: 158,691 (1.13%)
    - `No Charge`: 40,118 (0.28%)
    - `Dispute`: 8,050 (0.06%)
  - Total Cash trips: 11,019,572 (~78.2%).
  - Total Credit trips: 3,024,673 (~21.5%).
- **Vendors (`vendor_name`):**
  - `VTS` (Vehicle Tracking System): 6,848,556 (48.60%)
  - `CMT` (Creative Mobile Technologies): 6,380,959 (45.28%)
  - `DDS` (Digital Dispatch System): 862,898 (6.12%)
- **Rate Code (`Rate_Code`):**
  - Single unique value: `NULL` (14,092,413 rows).
- **Store and Forward (`store_and_forward`):**
  - `NULL`: 14,091,189 rows
  - `0.0`: 1,212 rows
  - `1.0`: 12 rows

### 2.7 Financial Metrics & Distribution
- **Fare Breakdown:**
  - `Fare_Amt`: min `$2.50`, max `$200.00`, mean `$9.50`
  - `Tip_Amt`: min `$0.00`, max `$100.00`, mean `$0.46`
  - `surcharge`: min `$0.00`, max `$5.00`, mean `$0.18`
  - `Tolls_Amt`: min `$0.00`, max `$20.00`, mean `$0.12`
  - `Total_Amt`: min `$2.50`, max `$234.00`, mean `$10.26`
- **Negative Financials:**
  - Negative fares, tips, and totals in January 2009: **0 records** (all amounts >= 0).
- **Tip Quantiles:**
  - 25th, 50th, and 75th percentiles of `Tip_Amt` are all `$0.00` because 78%+ of rides were paid in Cash (where tips are not captured by the electronic meter).

---

## 3. Recommended Pipeline Actions by Medallion Layer

### Bronze Layer (Raw Ingestion)
1. **Schema Preservation:** Ingest data as-is without dropping columns, maintaining fidelity to raw parquet files.
2. **Physical Partitioning:** Partition strictly by `pickup_date` (derived from `Trip_Pickup_DateTime`), not by input filename, ensuring multi-month edge trips land in correct partitions.

### Silver Layer (Cleaning & Modeling)
1. **Column Standardization:**
   - Standardize all column names to lowercase `snake_case`.
   - Rename financial fields to target schema: `fare_amt` -> `fare_amount`, `tip_amt` -> `tip_amount`, `total_amt` -> `total_amount`, etc.
2. **Timestamp Casting & Validation:**
   - Cast pickup/dropoff string fields to `TimestampType`.
   - Filter out invalid timestamp orders: `dropoff_datetime > pickup_datetime` (drops 175,082 records).
   - Filter unrealistic durations (e.g., duration between 1 minute and 24 hours).
3. **Physical Validation Rules:**
   - Filter passenger count: `passenger_count BETWEEN 1 AND 6` (drops 718 zero-passenger records and unrealistic outliers).
   - Filter trip distance: `trip_distance > 0` (or flag zero-distance trips with positive fares for fraud analysis).
4. **Coordinate Filtering / Flagging:**
   - Filter or nullify GPS coordinates falling outside the New York metropolitan bounding box (`Start_Lon BETWEEN -74.5 AND -73.5`, `Start_Lat BETWEEN 40.4 AND 41.0`).
5. **Categorical Normalization:**
   - Normalize `payment_type`: `TRIM(UPPER(payment_type))` to unify `CASH`/`Cash` and `CREDIT`/`Credit`.
   - Handle 100% null `rate_code`: Map to an explicit `-1` or `UNKNOWN` surrogate key in `dim_rate_codes` rather than executing an inner join that would eliminate all records.
6. **Deduplication:**
   - Drop the 31 exact duplicate records.

### Gold Layer (Aggregations & Star Schema)
1. **Star Schema Key Mapping:**
   - Generate consistent surrogate keys for `dim_vendors` (`VTS`, `CMT`, `DDS`) and `dim_payment_types` (`CASH`, `CREDIT`, `NO CHARGE`, `DISPUTE`).
2. **Business Aggregates:**
   - Calculate KPIs (Daily revenue, trip volume, average fare, average trip duration) exclusively on cleaned Silver fact records.
