"""
Operation: Cerebro Restore - ETL Pipeline
S.H.I.E.L.D. Data Engineering Pipeline

This DAG ingests fragmented hero data from multiple sources,
performs data quality checks, transforms and loads into the data warehouse.
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
import pandas as pd
import json
import os
from typing import Dict, List, Any
import logging

# Configuration
DEFAULT_ARGS = {
    'owner': 'shield_data_engineering',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

DATA_DIR = '/opt/airflow/data'
RAW_DATA_DIR = f'{DATA_DIR}/raw'
QUARANTINE_DIR = f'{DATA_DIR}/quarantine'

# Ensure directories exist
os.makedirs(QUARANTINE_DIR, exist_ok=True)


def initialize_database(**context):
    """Initialize database schema if it doesn't exist"""
    logging.info("Initializing database schema...")
    
    try:
        # Use the datawarehouse connection (it should connect to the datawarehouse database)
        hook = PostgresHook(postgres_conn_id='datawarehouse')
        
        # Read the schema creation part of init_dw.sql (skip the CREATE DATABASE and user creation lines)
        with open('/opt/airflow/sql/init_dw.sql', 'r') as f:
            lines = f.readlines()
        
        # Skip lines until we get past the \c datawarehouse command
        # Also separate COMMENT statements to handle them separately
        schema_sql_lines = []
        comment_sql_lines = []
        skip = True
        in_comments = False
        
        for line in lines:
            if '\\c datawarehouse' in line:
                skip = False
                continue
            if not skip and line.strip():
                # Skip database/user creation commands
                if any(cmd in line for cmd in ['CREATE DATABASE', 'CREATE USER', 'GRANT ALL PRIVILEGES ON DATABASE']):
                    continue
                # Separate COMMENT statements
                if 'COMMENT ON' in line or in_comments:
                    comment_sql_lines.append(line)
                    in_comments = ';' not in line  # Multi-line comments
                else:
                    schema_sql_lines.append(line)
        
        schema_sql = ''.join(schema_sql_lines)
        comment_sql = ''.join(comment_sql_lines)
        
        # Execute schema creation (will skip if already exists due to IF NOT EXISTS)
        hook.run(schema_sql)
        logging.info("Database schema created/verified successfully!")
        
        # Try to add comments, but don't fail if we can't (permission issues)
        if comment_sql.strip():
            try:
                hook.run(comment_sql)
                logging.info("Comments added successfully!")
            except Exception as comment_error:
                logging.warning(f"Could not add comments (non-fatal): {str(comment_error)}")
        
    except Exception as e:
        logging.error(f"Error initializing database: {str(e)}")
        raise


def log_etl_start(**context):
    """Log the start of ETL run"""
    hook = PostgresHook(postgres_conn_id='datawarehouse')
    
    sql = """
    INSERT INTO dw.etl_run_log (dag_id, task_id, execution_date, status, started_at)
    VALUES (%s, %s, %s, %s, CURRENT_TIMESTAMP)
    RETURNING run_id;
    """
    
    # Convert execution_date to string to avoid Proxy object issues
    execution_date_str = str(context['logical_date'])
    
    result = hook.get_first(sql, parameters=(
        context['dag'].dag_id,
        context['task'].task_id,
        execution_date_str,
        'RUNNING'
    ))
    
    logging.info(f"ETL Run logged with ID: {result[0]}")
    return result[0]


def ingest_heroes(**context):
    """Ingest heroes CSV into staging"""
    logging.info("Ingesting Heroes data...")
    
    df = pd.read_csv(f'{RAW_DATA_DIR}/heroes.csv')
    logging.info(f"Read {len(df)} hero records (includes duplicates)")
    
    # Quarantine records with null hero_id
    bad_records = df[df['hero_id'].isna()]
    if len(bad_records) > 0:
        quarantine_records('heroes', bad_records, 'Null hero_id')
        df = df[df['hero_id'].notna()]
    
    hook = PostgresHook(postgres_conn_id='datawarehouse')
    conn = hook.get_conn()
    cursor = conn.cursor()
    
    # Truncate staging for idempotency
    cursor.execute("TRUNCATE TABLE staging.heroes_raw;")
    
    for _, row in df.iterrows():
        cursor.execute("""
            INSERT INTO staging.heroes_raw (hero_id, name, alter_ego, first_appearance)
            VALUES (%s, %s, %s, %s);
        """, (
            int(row['hero_id']),
            str(row['name']),
            str(row['alter_ego']),
            pd.to_datetime(row['first_appearance'])
        ))
    
    conn.commit()
    cursor.close()
    conn.close()
    
    logging.info(f"Loaded {len(df)} hero records to staging")
    return len(df)


def ingest_mission_logs(**context):
    """Ingest mission logs JSON into staging"""
    logging.info("Ingesting Mission Logs...")
    
    # Read JSON
    with open(f'{RAW_DATA_DIR}/mission_logs.json', 'r') as f:
        missions = json.load(f)
    
    logging.info(f"Read {len(missions)} mission records")
    
    hook = PostgresHook(postgres_conn_id='datawarehouse')
    conn = hook.get_conn()
    cursor = conn.cursor()
    
    # Truncate staging table (idempotency)
    cursor.execute("TRUNCATE TABLE staging.mission_logs_raw;")
    
    quarantined = 0
    loaded = 0
    
    for mission in missions:
        # Data Quality Check: mission_id is required
        if not mission.get('mission_id'):
            quarantine_records('mission_logs', [mission], 'Missing mission_id')
            quarantined += 1
            continue
        
        # Parse timestamp (handle different timezones)
        timestamp_raw = mission.get('timestamp', '')
        try:
            timestamp_utc = pd.to_datetime(timestamp_raw).tz_convert('UTC')
        except Exception as e:
            logging.warning(f"Failed to parse timestamp for {mission['mission_id']}: {e}")
            timestamp_utc = None
        
        # Extract damage report (may be missing)
        damage_report = mission.get('damage_report', {})
        
        cursor.execute("""
            INSERT INTO staging.mission_logs_raw (
                mission_id, hero_ids, location, timestamp_raw, timestamp_utc,
                outcome, structural_damage, civilian_casualties, estimated_cost
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s);
        """, (
            mission['mission_id'],
            mission.get('hero_ids', []),
            mission.get('location'),
            timestamp_raw,
            timestamp_utc,
            mission.get('outcome'),
            damage_report.get('structural_damage'),
            damage_report.get('civilian_casualties'),
            damage_report.get('estimated_cost')
        ))
        loaded += 1
    
    conn.commit()
    cursor.close()
    conn.close()
    
    logging.info(f"Loaded {loaded} mission records to staging ({quarantined} quarantined)")
    return loaded


def ingest_biometrics(**context):
    """Ingest biometrics parquet into staging"""
    logging.info("Ingesting Biometric Telemetry...")
    
    # Generate parquet if it doesn't exist
    parquet_path = f'{RAW_DATA_DIR}/biometrics.parquet'
    if not os.path.exists(parquet_path):
        logging.info("Generating biometrics.parquet...")
        generate_biometrics_data()
    
    # Read Parquet
    df = pd.read_parquet(parquet_path)
    logging.info(f"Read {len(df)} biometric records")
    
    # Data Quality Check: Required fields
    required_fields = ['timestamp', 'hero_id', 'mission_id']
    bad_mask = df[required_fields].isna().any(axis=1)
    bad_records = df[bad_mask]
    
    if len(bad_records) > 0:
        quarantine_records('biometrics', bad_records, 'Missing required fields')
        df = df[~bad_mask]
    
    # Load to staging in batches (for performance)
    hook = PostgresHook(postgres_conn_id='datawarehouse')
    conn = hook.get_conn()
    cursor = conn.cursor()
    
    # Truncate staging table (idempotency)
    cursor.execute("TRUNCATE TABLE staging.biometrics_raw;")
    
    batch_size = 1000
    for i in range(0, len(df), batch_size):
        batch = df.iloc[i:i+batch_size]
        
        for _, row in batch.iterrows():
            cursor.execute("""
                INSERT INTO staging.biometrics_raw (
                    timestamp, hero_id, mission_id, heart_rate, stress_level, energy_output
                ) VALUES (%s, %s, %s, %s, %s, %s);
            """, (
                row['timestamp'],
                int(row['hero_id']),
                row['mission_id'],
                int(row['heart_rate']),
                int(row['stress_level']),
                int(row['energy_output'])
            ))
        
        conn.commit()
        logging.info(f"Loaded batch {i//batch_size + 1}/{(len(df)-1)//batch_size + 1}")
    
    cursor.close()
    conn.close()
    
    logging.info(f"Loaded {len(df)} biometric records to staging")
    return len(df)


def generate_biometrics_data():
    """Generate biometrics.parquet file"""
    import random
    from datetime import datetime, timedelta
    
    random.seed(42)
    records = []
    
    missions = [
        ("M001", [1, 2, 6], datetime(2024, 1, 15, 14, 30), 120),
        ("M002", [4, 5], datetime(2024, 1, 20, 9, 15), 180),
        ("M003", [3, 7], datetime(2024, 2, 1, 18, 45), 90),
        ("M004", [1, 3, 5], datetime(2024, 2, 10, 11, 0), 60),
        ("M005", [2, 4, 6], datetime(2024, 2, 15, 16, 30), 240),
        ("M006", [8], datetime(2024, 3, 1, 20, 0), 45),
        ("M007", [1, 2, 3, 4, 5, 6], datetime(2024, 3, 15, 10, 0), 300),
        ("M008", [5, 8], datetime(2024, 3, 20, 13, 30), 75),
        ("M009", [4], datetime(2024, 4, 1, 15, 0), 150),
        ("M010", [1, 7], datetime(2024, 4, 10, 8, 0), 60),
    ]
    
    for mission_id, hero_ids, start_time, duration_mins in missions:
        num_readings = duration_mins * 6
        
        for hero_id in hero_ids:
            base_heart_rate = {1: 75, 2: 70, 3: 68, 4: 90, 5: 85, 6: 72, 7: 70, 8: 73}.get(hero_id, 75)
            base_stress = {1: 40, 2: 30, 3: 25, 4: 70, 5: 35, 6: 20, 7: 28, 8: 45}.get(hero_id, 40)
            base_energy = {1: 500, 2: 800, 3: 450, 4: 1200, 5: 1500, 6: 600, 7: 400, 8: 900}.get(hero_id, 500)
            
            for i in range(num_readings):
                timestamp = start_time + timedelta(seconds=i * 10)
                stress_multiplier = 1 + (i / num_readings) * 0.5
                
                records.append({
                    "timestamp": timestamp,
                    "hero_id": hero_id,
                    "mission_id": mission_id,
                    "heart_rate": int(base_heart_rate * stress_multiplier + random.randint(-10, 20)),
                    "stress_level": min(100, int(base_stress * stress_multiplier + random.randint(-5, 15))),
                    "energy_output": int(base_energy * (0.8 + random.random() * 0.4))
                })
    
    df = pd.DataFrame(records)
    df.to_parquet(f'{RAW_DATA_DIR}/biometrics.parquet')
    logging.info(f"Generated biometrics.parquet with {len(df)} records")


def quarantine_records(source_table: str, records: Any, reason: str):
    """Quarantine bad records"""
    hook = PostgresHook(postgres_conn_id='datawarehouse')
    conn = hook.get_conn()
    cursor = conn.cursor()
    
    if isinstance(records, pd.DataFrame):
        records = records.to_dict('records')
    elif not isinstance(records, list):
        records = [records]
    
    for record in records:
        cursor.execute("""
            INSERT INTO staging.quarantine (source_table, record_data, reason)
            VALUES (%s, %s, %s);
        """, (source_table, json.dumps(record, default=str), reason))
    
    conn.commit()
    cursor.close()
    conn.close()
    
    logging.warning(f"Quarantined {len(records)} records from {source_table}: {reason}")


def transform_heroes(**context):
    """Deduplicate and standardize hero names"""
    logging.info("Transforming Heroes...")
    
    hook = PostgresHook(postgres_conn_id='datawarehouse')
    
    # Deduplicate and standardize
    sql = """
    INSERT INTO dw.dim_heroes (hero_id, name, alter_ego, first_appearance)
    SELECT DISTINCT ON (hero_id)
        hero_id,
        -- Standardize name: Title case, remove extra spaces
        INITCAP(TRIM(REGEXP_REPLACE(name, '\\s+', ' ', 'g'))) as name,
        -- Standardize alter_ego
        INITCAP(TRIM(alter_ego)) as alter_ego,
        first_appearance
    FROM staging.heroes_raw
    WHERE hero_id IS NOT NULL
    ORDER BY hero_id, loaded_at DESC
    ON CONFLICT (hero_id) DO UPDATE SET
        name = EXCLUDED.name,
        alter_ego = EXCLUDED.alter_ego,
        first_appearance = EXCLUDED.first_appearance,
        updated_at = CURRENT_TIMESTAMP;
    """
    
    hook.run(sql)
    logging.info("Heroes transformed and loaded to dim_heroes")


def transform_missions(**context):
    """Transform missions and calculate risk levels"""
    logging.info("Transforming Missions...")
    
    hook = PostgresHook(postgres_conn_id='datawarehouse')
    
    # Transform and classify risk
    sql = """
    INSERT INTO dw.dim_missions (
        mission_id, location, timestamp_utc, outcome,
        structural_damage, civilian_casualties, estimated_cost, risk_level
    )
    SELECT 
        mission_id,
        location,
        timestamp_utc,
        COALESCE(outcome, 'Unknown') as outcome,
        structural_damage,
        civilian_casualties,
        estimated_cost,
        CASE 
            WHEN structural_damage > 10000 THEN 'High Risk'
            WHEN structural_damage >= 5000 THEN 'Medium Risk'
            ELSE 'Low Risk'
        END as risk_level
    FROM staging.mission_logs_raw
    WHERE mission_id IS NOT NULL
    ON CONFLICT (mission_id) DO UPDATE SET
        location = EXCLUDED.location,
        timestamp_utc = EXCLUDED.timestamp_utc,
        outcome = EXCLUDED.outcome,
        structural_damage = EXCLUDED.structural_damage,
        civilian_casualties = EXCLUDED.civilian_casualties,
        estimated_cost = EXCLUDED.estimated_cost,
        risk_level = EXCLUDED.risk_level,
        updated_at = CURRENT_TIMESTAMP;
    """
    
    hook.run(sql)
    logging.info("Missions transformed and loaded to dim_missions")


def transform_mission_hero_bridge(**context):
    """Build mission-hero bridge table"""
    logging.info("Creating Mission-Hero relationships...")
    
    hook = PostgresHook(postgres_conn_id='datawarehouse')
    
    # Clear existing relationships (idempotency)
    hook.run("DELETE FROM dw.bridge_mission_hero;")
    
    # Build bridge table
    sql = """
    INSERT INTO dw.bridge_mission_hero (mission_key, hero_key)
    SELECT DISTINCT
        m.mission_key,
        h.hero_key
    FROM staging.mission_logs_raw mlr
    CROSS JOIN LATERAL unnest(mlr.hero_ids) as unnested_hero_id
    JOIN dw.dim_missions m ON m.mission_id = mlr.mission_id
    JOIN dw.dim_heroes h ON h.hero_id = unnested_hero_id;
    """
    
    hook.run(sql)
    logging.info("Mission-Hero bridge table populated")


def transform_biometrics(**context):
    """Aggregate biometrics to 1-minute intervals"""
    logging.info("Aggregating Biometric data...")
    
    hook = PostgresHook(postgres_conn_id='datawarehouse')
    
    # Aggregate and load (idempotency: delete existing then insert)
    sql = """
    -- Delete existing fact records
    DELETE FROM dw.fact_biometrics;
    
    -- Insert aggregated data
    INSERT INTO dw.fact_biometrics (
        mission_key, hero_key, timestamp_minute,
        avg_heart_rate, max_heart_rate, min_heart_rate,
        avg_stress_level, max_stress_level,
        avg_energy_output, max_energy_output,
        reading_count
    )
    SELECT 
        m.mission_key,
        h.hero_key,
        DATE_TRUNC('minute', br.timestamp) as timestamp_minute,
        ROUND(AVG(br.heart_rate)::numeric, 2) as avg_heart_rate,
        MAX(br.heart_rate) as max_heart_rate,
        MIN(br.heart_rate) as min_heart_rate,
        ROUND(AVG(br.stress_level)::numeric, 2) as avg_stress_level,
        MAX(br.stress_level) as max_stress_level,
        ROUND(AVG(br.energy_output)::numeric, 2) as avg_energy_output,
        MAX(br.energy_output) as max_energy_output,
        COUNT(*) as reading_count
    FROM staging.biometrics_raw br
    JOIN dw.dim_heroes h ON h.hero_id = br.hero_id
    JOIN dw.dim_missions m ON m.mission_id = br.mission_id
    GROUP BY m.mission_key, h.hero_key, DATE_TRUNC('minute', br.timestamp);
    """
    
    hook.run(sql)
    logging.info("Biometrics aggregated and loaded to fact_biometrics")


def data_quality_report(**context):
    """Generate data quality report"""
    logging.info("Generating Data Quality Report...")
    
    hook = PostgresHook(postgres_conn_id='datawarehouse')
    
    # Get counts
    hero_count = hook.get_first("SELECT COUNT(*) FROM dw.dim_heroes;")[0]
    mission_count = hook.get_first("SELECT COUNT(*) FROM dw.dim_missions;")[0]
    fact_count = hook.get_first("SELECT COUNT(*) FROM dw.fact_biometrics;")[0]
    quarantine_count = hook.get_first("SELECT COUNT(*) FROM staging.quarantine;")[0]
    
    report = f"""
    ════════════════════════════════════════════════════════════
    DATA QUALITY REPORT - Operation: Cerebro Restore
    ════════════════════════════════════════════════════════════
    
    Heroes Dimension:        {hero_count:,} records
    Missions Dimension:      {mission_count:,} records
    Biometrics Fact:         {fact_count:,} aggregated records
    Quarantined Records:     {quarantine_count:,} records
    
    Pipeline Status: SUCCESS
    Data Warehouse Ready for Analytics!
    ════════════════════════════════════════════════════════════
    """
    
    logging.info(report)
    print(report)
    
    return {
        'heroes': hero_count,
        'missions': mission_count,
        'biometrics': fact_count,
        'quarantined': quarantine_count
    }


# Define the DAG
with DAG(
    'cerebro_restore_pipeline',
    default_args=DEFAULT_ARGS,
    description='S.H.I.E.L.D. Data Pipeline - Restore fragmented hero data',
    schedule_interval='@daily',
    catchup=False,
    max_active_runs=1,
    tags=['shield', 'etl', 'heroes'],
) as dag:
    
    # Task 0: Initialize database schema
    init_db = PythonOperator(
        task_id='initialize_database',
        python_callable=initialize_database,
    )
    
    # Task 1: Log ETL start
    log_start = PythonOperator(
        task_id='log_etl_start',
        python_callable=log_etl_start,
    )
    
    # Task 1-3: Ingestion (can run in parallel)
    ingest_heroes_task = PythonOperator(
        task_id='ingest_heroes',
        python_callable=ingest_heroes,
    )
    
    ingest_missions_task = PythonOperator(
        task_id='ingest_mission_logs',
        python_callable=ingest_mission_logs,
    )
    
    ingest_biometrics_task = PythonOperator(
        task_id='ingest_biometrics',
        python_callable=ingest_biometrics,
    )
    
    # Task 4-5: Transform dimensions (must run after ingestion)
    transform_heroes_task = PythonOperator(
        task_id='transform_heroes',
        python_callable=transform_heroes,
    )
    
    transform_missions_task = PythonOperator(
        task_id='transform_missions',
        python_callable=transform_missions,
    )
    
    # Task 6: Build bridge table (must run after both dimensions)
    transform_bridge_task = PythonOperator(
        task_id='transform_mission_hero_bridge',
        python_callable=transform_mission_hero_bridge,
    )
    
    # Task 7: Transform biometrics (must run after bridge)
    transform_biometrics_task = PythonOperator(
        task_id='transform_biometrics',
        python_callable=transform_biometrics,
    )
    
    # Task 8: Data quality report
    quality_report_task = PythonOperator(
        task_id='data_quality_report',
        python_callable=data_quality_report,
    )
    
    # Define task dependencies
    init_db >> log_start >> [ingest_heroes_task, ingest_missions_task, ingest_biometrics_task]
    
    ingest_heroes_task >> transform_heroes_task
    ingest_missions_task >> transform_missions_task
    
    [transform_heroes_task, transform_missions_task] >> transform_bridge_task
    
    [transform_bridge_task, ingest_biometrics_task] >> transform_biometrics_task
    
    transform_biometrics_task >> quality_report_task

