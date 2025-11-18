# Data Dictionary

This file documents data sources and column mappings used in the project.

  - INVOICE: Invoice number
  - INVOICE_DATE: Date of transaction
  - CUSTOMER_ID: Unique customer identifier
  - QUANTITY: Quantity purchased
  - PRICE: Unit price
  - TOTAL_AMOUNT: Computed as QUANTITY * PRICE

Add more table-specific documentation here.

## RFM_FEATURES

**Purpose**: Customer-level RFM analysis with scores, segments, and derived metrics
**Updated by**: `src/02_feature_engineering/compute_rfm_snowpark.py`
**Refresh Pattern**: Full overwrite (typically daily/weekly)
**Grain**: One row per CUSTOMER_ID

| Column | Type | Nullable | Description |
|--------|------|----------|-------------|
| CUSTOMER_ID | VARCHAR(50) | NO | Unique customer identifier |
| RECENCY | INTEGER | NO | Days since last purchase |
| FREQUENCY | INTEGER | NO | Total distinct invoices |
| MONETARY | DECIMAL(18,2) | NO | Total lifetime spend |
| R_SCORE | INTEGER | NO | Recency quintile (5=best) |
| F_SCORE | INTEGER | NO | Frequency quintile (5=best) |
| M_SCORE | INTEGER | NO | Monetary quintile (5=best) |
| RFM_SCORE | DECIMAL | NO | Weighted composite (1.0–5.0) |
| RFM_SEGMENT | VARCHAR(3) | NO | Score concatenation (e.g., '545') |
| CUSTOMER_SEGMENT | VARCHAR(50) | NO | Business segment label |
| SEGMENT_DESCRIPTION | VARCHAR(500) | YES | Segment explanation |
| AVG_ORDER_VALUE | DECIMAL(18,2) | YES | Average transaction value |
| UNIQUE_PRODUCTS | INTEGER | YES | Distinct SKUs purchased |
| CUSTOMER_LIFETIME_DAYS | INTEGER | YES | Days from first to last purchase |
| PURCHASE_FREQUENCY_RATE | DECIMAL | YES | Transactions per day |
| FEATURE_CREATED_AT | TIMESTAMP_NTZ | YES | Feature computation timestamp |
| ANALYSIS_DATE | DATE | YES | Reference date for recency |

### Downstream Usage
- Churn modeling (`src/03_ml_model`)
- Customer segmentation dashboards (`src/05_visualization`)
