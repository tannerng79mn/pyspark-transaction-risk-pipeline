# Mini Project 02 — PySpark Transaction Risk Pipeline

## What this pipeline does
An end-to-end data pipeline built with PySpark that processes raw transaction data,
validates records, enriches with customer information, and generates a fraud risk report.

## Pipeline steps
1. Load `transactions.csv` with an explicit schema — never trust inferSchema on messy data
2. Validate — filter out records with missing `customer_id` or invalid `amount`
3. Enrich — LEFT JOIN valid transactions with customer reference data
4. Aggregate — calculate total purchases, total refunds, and refund count per customer
5. Score — calculate `refund_rate_pct` with division-by-zero protection
6. Classify — assign risk category (high / medium / low) including zero-purchase refund detection
7. Write — output high and medium risk customers to Parquet format

## How PySpark differs from Pandas

| Concept | Pandas | PySpark |
|---|---|---|
| Execution | Eager — runs immediately | Lazy — builds a plan, executes on action |
| Scale | Single machine | Distributed across a cluster |
| Mutation | Possible — need `.copy()` | Impossible — DataFrames are immutable |
| Aggregation | `.groupby().agg()` | `.groupBy().agg()` with `F.when()` |
| New columns | Direct assignment | `.withColumn()` |
| Output format | CSV | Parquet (columnar, compressed) |

## Key concepts demonstrated
- Explicit schema definition with `StructType`
- Lazy evaluation — transformations build a query plan
- Immutability — no `.copy()` needed
- Conditional aggregation with `F.when()` — equivalent to SQL CASE WHEN
- Division-by-zero protection using `F.when().otherwise()`
- Parquet output partitioned for downstream consumption

## Tech stack
- Python 3.11
- PySpark 4.x
- Java 17 (Temurin)
- Windows local mode (`local[*]`)