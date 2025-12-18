# Architecture Documentation

## System Overview

```mermaid
graph TB
    subgraph DataSources["DATA SOURCES"]
        CSV["heroes.csv<br/>(duplicates, messy formatting)"]
        JSON["mission_logs.json<br/>(nested, missing fields)"]
        PARQUET["biometrics.parquet<br/>(high-frequency sensor data)"]
    end

    subgraph Airflow["APACHE AIRFLOW ORCHESTRATOR"]
        DAG["DAG: cerebro_restore_pipeline"]
        INGEST["1. Ingest (Parallel)"]
        QUALITY["2. Data Quality Checks"]
        TRANSFORM["3. Transform<br/>(Standardize, Flatten, Aggregate)"]
        LOAD["4. Load to Warehouse"]
        REPORT["5. Quality Report"]
        
        DAG --> INGEST
        INGEST --> QUALITY
        QUALITY --> TRANSFORM
        TRANSFORM --> LOAD
        LOAD --> REPORT
    end

    subgraph Staging["STAGING LAYER (PostgreSQL)"]
        STAGING_H["staging.heroes_raw"]
        STAGING_M["staging.mission_logs_raw"]
        STAGING_B["staging.biometrics_raw"]
        QUARANTINE["staging.quarantine<br/>(bad records)"]
    end

    subgraph Warehouse["DATA WAREHOUSE (Star Schema)"]
        subgraph Dimensions
            DIM_H["dim_heroes<br/>(deduplicated, standardized)"]
            DIM_M["dim_missions<br/>(risk levels, normalized)"]
            BRIDGE["bridge_mission_hero<br/>(many-to-many)"]
        end
        subgraph Facts
            FACT_B["fact_biometrics<br/>(aggregated to 1-min intervals)"]
        end
    end

    subgraph Analytics["ANALYTICS & QUERIES"]
        Q1["Challenge Query 1: Hulk Factor"]
        Q2["Challenge Query 2: Reliability"]
        Q3["10+ Additional Analytics"]
    end

    CSV --> INGEST
    JSON --> INGEST
    PARQUET --> INGEST

    INGEST --> STAGING_H
    INGEST --> STAGING_M
    INGEST --> STAGING_B
    QUALITY -.-> QUARANTINE

    STAGING_H --> TRANSFORM
    STAGING_M --> TRANSFORM
    STAGING_B --> TRANSFORM

    TRANSFORM --> DIM_H
    TRANSFORM --> DIM_M
    TRANSFORM --> BRIDGE
    TRANSFORM --> FACT_B

    DIM_H --> Analytics
    DIM_M --> Analytics
    BRIDGE --> Analytics
    FACT_B --> Analytics

    style DataSources fill:#e1f5ff
    style Airflow fill:#fff4e1
    style Staging fill:#ffe1f5
    style Warehouse fill:#e1ffe1
    style Analytics fill:#f5e1ff
```

## Data Model

```mermaid
erDiagram
    dim_heroes ||--o{ bridge_mission_hero : "participates in"
    dim_missions ||--o{ bridge_mission_hero : "has"
    dim_heroes ||--o{ fact_biometrics : "generates"
    dim_missions ||--o{ fact_biometrics : "has"

    dim_heroes {
        SERIAL hero_key PK
        INTEGER hero_id UK
        VARCHAR name
        VARCHAR alter_ego
        DATE first_appearance
    }

    dim_missions {
        SERIAL mission_key PK
        VARCHAR mission_id UK
        VARCHAR location
        TIMESTAMP timestamp_utc
        VARCHAR outcome
        INTEGER structural_damage
        VARCHAR risk_level
    }

    bridge_mission_hero {
        INTEGER mission_key FK
        INTEGER hero_key FK
    }

    fact_biometrics {
        SERIAL biometric_key PK
        INTEGER mission_key FK
        INTEGER hero_key FK
        TIMESTAMP timestamp_minute
        DECIMAL avg_heart_rate
        DECIMAL avg_stress_level
        DECIMAL avg_energy_output
        INTEGER reading_count
    }
```

**Star Schema:**
- `dim_heroes` - 8 unique heroes (deduplicated)
- `dim_missions` - 10 missions with risk levels
- `bridge_mission_hero` - Many-to-many relationships
- `fact_biometrics` - Aggregated telemetry (1-min intervals)

## Key Features

### Idempotency
Pipeline can run multiple times safely:
- Staging tables truncated before load
- Dimensions use UPSERT pattern
- Facts use DELETE + INSERT

### Data Quality
- Null validation on primary keys
- Bad records → `staging.quarantine` table
- Name standardization (INITCAP + regex)
- Timezone normalization to UTC
