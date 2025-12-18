-- Initialize Data Warehouse Database and Schema
-- Operation: Cerebro Restore

-- Create the data warehouse database and user
CREATE DATABASE datawarehouse;
CREATE USER dwuser WITH PASSWORD 'dwpassword';
GRANT ALL PRIVILEGES ON DATABASE datawarehouse TO dwuser;

-- Connect to data warehouse
\c datawarehouse;

-- Grant schema permissions
GRANT ALL ON SCHEMA public TO dwuser;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT ALL ON TABLES TO dwuser;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT ALL ON SEQUENCES TO dwuser;

-- ============================================================================
-- STAGING SCHEMA (Raw ingestion layer)
-- ============================================================================

CREATE SCHEMA IF NOT EXISTS staging;
GRANT ALL ON SCHEMA staging TO dwuser;
ALTER DEFAULT PRIVILEGES IN SCHEMA staging GRANT ALL ON TABLES TO dwuser;

-- Staging: Heroes (raw ingestion)
CREATE TABLE IF NOT EXISTS staging.heroes_raw (
    hero_id INTEGER,
    name VARCHAR(255),
    alter_ego VARCHAR(255),
    first_appearance DATE,
    loaded_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Staging: Mission Logs (flattened from JSON)
CREATE TABLE IF NOT EXISTS staging.mission_logs_raw (
    mission_id VARCHAR(50),
    hero_ids INTEGER[],
    location VARCHAR(255),
    timestamp_raw VARCHAR(100),  -- Store original before parsing
    timestamp_utc TIMESTAMP,
    outcome VARCHAR(50),
    structural_damage INTEGER,
    civilian_casualties INTEGER,
    estimated_cost BIGINT,
    loaded_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Staging: Biometrics (raw sensor data)
CREATE TABLE IF NOT EXISTS staging.biometrics_raw (
    timestamp TIMESTAMP,
    hero_id INTEGER,
    mission_id VARCHAR(50),
    heart_rate INTEGER,
    stress_level INTEGER,
    energy_output INTEGER,
    loaded_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Quarantine table for bad data
CREATE TABLE IF NOT EXISTS staging.quarantine (
    source_table VARCHAR(100),
    record_data JSONB,
    reason TEXT,
    quarantined_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- ============================================================================
-- DATA WAREHOUSE SCHEMA (Star Schema)
-- ============================================================================

CREATE SCHEMA IF NOT EXISTS dw;
GRANT ALL ON SCHEMA dw TO dwuser;
ALTER DEFAULT PRIVILEGES IN SCHEMA dw GRANT ALL ON TABLES TO dwuser;

-- Dimension: Heroes (deduplicated and cleaned)
CREATE TABLE IF NOT EXISTS dw.dim_heroes (
    hero_key SERIAL PRIMARY KEY,
    hero_id INTEGER UNIQUE NOT NULL,
    name VARCHAR(255) NOT NULL,
    alter_ego VARCHAR(255),
    first_appearance DATE,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_dim_heroes_id ON dw.dim_heroes(hero_id);

-- Dimension: Missions
CREATE TABLE IF NOT EXISTS dw.dim_missions (
    mission_key SERIAL PRIMARY KEY,
    mission_id VARCHAR(50) UNIQUE NOT NULL,
    location VARCHAR(255),
    timestamp_utc TIMESTAMP NOT NULL,
    outcome VARCHAR(50),
    structural_damage INTEGER,
    civilian_casualties INTEGER,
    estimated_cost BIGINT,
    risk_level VARCHAR(20),  -- Derived: High/Medium/Low based on damage
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_dim_missions_id ON dw.dim_missions(mission_id);
CREATE INDEX IF NOT EXISTS idx_dim_missions_timestamp ON dw.dim_missions(timestamp_utc);
CREATE INDEX IF NOT EXISTS idx_dim_missions_risk ON dw.dim_missions(risk_level);

-- Bridge Table: Mission-Hero Many-to-Many
CREATE TABLE IF NOT EXISTS dw.bridge_mission_hero (
    mission_key INTEGER REFERENCES dw.dim_missions(mission_key),
    hero_key INTEGER REFERENCES dw.dim_heroes(hero_key),
    PRIMARY KEY (mission_key, hero_key)
);

CREATE INDEX IF NOT EXISTS idx_bridge_mission ON dw.bridge_mission_hero(mission_key);
CREATE INDEX IF NOT EXISTS idx_bridge_hero ON dw.bridge_mission_hero(hero_key);

-- Fact: Biometric Telemetry (Aggregated by minute)
CREATE TABLE IF NOT EXISTS dw.fact_biometrics (
    biometric_key SERIAL PRIMARY KEY,
    mission_key INTEGER REFERENCES dw.dim_missions(mission_key),
    hero_key INTEGER REFERENCES dw.dim_heroes(hero_key),
    timestamp_minute TIMESTAMP NOT NULL,
    avg_heart_rate DECIMAL(10,2),
    max_heart_rate INTEGER,
    min_heart_rate INTEGER,
    avg_stress_level DECIMAL(10,2),
    max_stress_level INTEGER,
    avg_energy_output DECIMAL(10,2),
    max_energy_output INTEGER,
    reading_count INTEGER,  -- Number of raw readings in this minute
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_fact_biometrics_mission ON dw.fact_biometrics(mission_key);
CREATE INDEX IF NOT EXISTS idx_fact_biometrics_hero ON dw.fact_biometrics(hero_key);
CREATE INDEX IF NOT EXISTS idx_fact_biometrics_timestamp ON dw.fact_biometrics(timestamp_minute);

-- ============================================================================
-- UTILITY VIEWS
-- ============================================================================

-- View: Mission with risk classification
CREATE OR REPLACE VIEW dw.vw_mission_analysis AS
SELECT 
    m.mission_id,
    m.location,
    m.timestamp_utc,
    m.outcome,
    m.structural_damage,
    m.civilian_casualties,
    m.estimated_cost,
    m.risk_level,
    COUNT(DISTINCT bmh.hero_key) as hero_count
FROM dw.dim_missions m
LEFT JOIN dw.bridge_mission_hero bmh ON m.mission_key = bmh.mission_key
GROUP BY m.mission_key, m.mission_id, m.location, m.timestamp_utc, 
         m.outcome, m.structural_damage, m.civilian_casualties, 
         m.estimated_cost, m.risk_level;

-- View: Hero performance summary
CREATE OR REPLACE VIEW dw.vw_hero_performance AS
SELECT 
    h.hero_id,
    h.name,
    h.alter_ego,
    COUNT(DISTINCT bmh.mission_key) as total_missions,
    SUM(CASE WHEN m.outcome = 'Success' THEN 1 ELSE 0 END) as successful_missions,
    AVG(fb.avg_stress_level) as avg_stress_level,
    AVG(fb.avg_energy_output) as avg_energy_output
FROM dw.dim_heroes h
LEFT JOIN dw.bridge_mission_hero bmh ON h.hero_key = bmh.hero_key
LEFT JOIN dw.dim_missions m ON bmh.mission_key = m.mission_key
LEFT JOIN dw.fact_biometrics fb ON fb.hero_key = h.hero_key AND fb.mission_key = m.mission_key
GROUP BY h.hero_key, h.hero_id, h.name, h.alter_ego;

-- ============================================================================
-- METADATA & AUDIT TABLES
-- ============================================================================

CREATE TABLE IF NOT EXISTS dw.etl_run_log (
    run_id SERIAL PRIMARY KEY,
    dag_id VARCHAR(100),
    task_id VARCHAR(100),
    execution_date TIMESTAMP,
    status VARCHAR(20),
    records_processed INTEGER,
    records_quarantined INTEGER,
    started_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    completed_at TIMESTAMP,
    error_message TEXT
);

CREATE INDEX IF NOT EXISTS idx_etl_run_log_dag ON dw.etl_run_log(dag_id);
CREATE INDEX IF NOT EXISTS idx_etl_run_log_status ON dw.etl_run_log(status);

-- ============================================================================
-- COMMENTS FOR DOCUMENTATION
-- ============================================================================

COMMENT ON SCHEMA staging IS 'Staging area for raw data ingestion before transformation';
COMMENT ON SCHEMA dw IS 'Data Warehouse - Star schema for analytics';

COMMENT ON TABLE dw.dim_heroes IS 'Dimension table containing deduplicated hero master data';
COMMENT ON TABLE dw.dim_missions IS 'Dimension table containing mission details with risk classification';
COMMENT ON TABLE dw.bridge_mission_hero IS 'Bridge table for many-to-many relationship between missions and heroes';
COMMENT ON TABLE dw.fact_biometrics IS 'Fact table containing aggregated biometric telemetry (1-minute intervals)';

COMMENT ON COLUMN dw.dim_missions.risk_level IS 'Derived field: High Risk (damage > 10000), Medium Risk (5000-10000), Low Risk (< 5000)';
COMMENT ON COLUMN dw.fact_biometrics.timestamp_minute IS 'Timestamp truncated to minute for aggregation';


