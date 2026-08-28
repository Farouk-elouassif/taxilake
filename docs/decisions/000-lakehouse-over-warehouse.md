# ADR-000: Choosing lakehouse Medallion architecture over data warehouse

## Status
Accepted

## Context
When thinking about the project, the stakeholders, business needs, and 
tech stack, one of the early questions was: what data architecture 
should we use? A data warehouse combined with a data lake for storage 
and querying? A lakehouse that combines both? Or a data warehouse 
implemented in a Postgres instance, and if so, what schema, snowflake 
or star?

To answer these questions we needed to understand the business needs 
and other teams' needs. In the context of this project we have four 
entities that consume data, each with different needs: leadership and 
stakeholders need business insights and final data to make decisions; 
analysts need data queryable via SQL with performance in mind; the 
ML/AI team needs data cleaned and ready for training and evaluation of 
models; and the fraud/security team needs low-latency data to detect 
fraud early — a need the lakehouse's flexibility can support via 
streaming ingestion in the future, even though the current pipeline is 
batch-based.

For these reasons we decided to go with a lakehouse, as each Medallion 
layer serves a different entity correctly: Silver for the ML/AI team, 
Gold for business stakeholders and analysts.

## Decision
Choosing lakehouse architecture with a Medallion (Bronze/Silver/Gold) 
layer structure.

## Consequences
- Three layers of data: Bronze, Silver, Gold.
- No RDBMS, so a table format tool (e.g. Apache Iceberg) is needed.
- High risk of duplicate processing, so idempotency must be handled 
  correctly.
- Data quality checks need to be precise to ensure good data reaches 
  downstream consumers.
- Harder to maintain than a warehouse deployed in an RDBMS such as 
  Postgres.

## Alternatives considered
- **Data warehouse in an RDBMS (e.g. Postgres, star or snowflake 
  schema)**: Rejected — well-suited for analysts and stakeholders, but 
  a poor fit for the ML/AI team's need for flexible, less-structured 
  training data, and doesn't scale cost-effectively to future 
  streaming needs.
- **Data lake + separate data warehouse**: Rejected — hard to maintain 
  two separate systems with duplicated data and inconsistent state 
  between them; doesn't cleanly answer current or potential future 
  needs.