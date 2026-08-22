# ADR-001: Choosing ELT Architecture instead of ETL

## Status
Accepted

## Context
When designing the pipeline, the question of whether to use ELT or ETL 
arose. In the context of our project, ETL means we get taxi data, make 
the transformations in RAM, and then upload to the different Medallion 
layers. This was not tolerated because of different factors: the size 
of the data (from 500MB to 1.5GB). On the other hand, with ELT we load 
data into our system first, then process it in place. Plus the 
architecture itself — Medallion architecture is used to combine the 
cheap storage of data lakes with the processing speed of data 
warehouses, so ELT is the more logical choice.

## Decision
The pipeline will be implemented using ELT architecture.

## Consequences
- Raw data is stored in the Bronze layer as-is from the source.
- Needs good state management so the pipeline doesn't produce duplicates.
- Needs good handling of IDs to guarantee idempotency.

## Alternatives considered
- **ETL**: Uploading the data into memory then handling it — Rejected. 
  Uploading this size of data into memory is not practical, especially 
  on commodity hardware and local environments.