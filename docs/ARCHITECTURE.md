# Architecture Overview

High level architecture describing Snowflake, Snowpark, Streamlit and model registry interactions.

Sections:
- Data ingestion and staging
- Feature engineering (RFM, churn labels)
- Model training (Snowpark ML)
- Model registry and deployment
- Monitoring and dashboards

Fill with diagrams and details as needed.
# Architecture and Dataflow

This document describes the end-to-end architecture and dataflow for the Snowpark Churn project.

## High-level pipeline
```mermaid
flowchart LR
    A[Excel dataset (Online Retail II)] -->|Clean & CSV| B[Stage @RAW_STAGE]
    B -->|COPY INTO| C[RAW_ONLINE_RETAIL]
    C -->|Aggregations & joins| D[RFM_FEATURES]
    D -->|Label rules| E[CHURN_LABELS]
    D -->|Train| F[Model: XGBoost]
    F -->|Register| G[(MODEL_REGISTRY)]
    F -->|Predict| H[CHURN_PREDICTIONS]
    C -->|DATE_TRUNC + agg| I[TS_DAILY_METRICS]
    C -->|DATE_TRUNC + agg| J[TS_WEEKLY_METRICS]
    I & J -->|Auto-ARIMA| K[FORECASTS]
    D & H & K --> L[Streamlit Dashboard]
```

## Snowpark client/server view
```mermaid
sequenceDiagram
    autonumber
    participant Dev as Developer (Local)
    participant Py as Snowpark Python (Client)
    participant SF as Snowflake (Server)

    Dev->>Py: Build DataFrame plan (select/filter/join)
    Py->>SF: Send logical plan
    SF-->>Py: Execute at scale (lazy -> eager)
    Py-->>Dev: Small results (.collect/.show)
    Dev->>Py: .write.save_as_table()
    Py->>SF: Create/Overwrite managed table
```

## Forecasting dataflow
```mermaid
flowchart TB
    TS[TS_WEEKLY_METRICS / TS_DAILY_METRICS]\n(DS, ORDERS, ITEMS_SOLD, REVENUE, CHURN_RATE)
    TS -->|pandas series| ARIMA[Auto-ARIMA]
    ARIMA -->|forecast + CI + meta| FC[FORECASTS]
    subgraph Write with types
      ARIMA --> M[METADATA VARIANT]
      ARIMA --> D[DS DATE]
      ARIMA --> T[CREATED_AT TIMESTAMP_NTZ]
    end
```

## Registry relationships
```mermaid
erDiagram
    MODEL_REGISTRY {
      string MODEL_ID
      string MODEL_NAME
      string VERSION
      string STATUS
      float ACCURACY
      float F1_SCORE
      variant TAGS
      timestamp CREATED_AT
      string PREVIOUS_VERSION
    }
```

## Streamlit pages and sources
```mermaid
flowchart LR
    subgraph Dashboard
      O[Overview]
      R[RFM Analysis]
      A[Action List]
      C[Customer 360°]
      M[Model Performance]
      F[Forecasting]
    end

    CHURN_PREDICTIONS --> O
    CHURN_PREDICTIONS --> A
    RFM_FEATURES --> R
    RFM_FEATURES --> C
    MODEL_REGISTRY --> M
    TS_DAILY_METRICS --> F
    TS_WEEKLY_METRICS --> F
    FORECASTS --> F
```

## Notes
- Most transformations run server-side in Snowflake via Snowpark (lazy until .collect()).
- Only collect small, summarized results locally. Use save_as_table/write for persistence.
- Forecast writes use typed conversions (DATE, TIMESTAMP_NTZ, VARIANT) for robustness.
