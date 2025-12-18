# Deliverables

## Challenge Query Answers

### Challenge Query 1: The Hulk Factor
**Question:** Which hero has the highest average `energy_output` during missions classified as "High Risk"? (High Risk = `structural_damage > 10,000`)

**Answer:**
- **Hero**: Thor (Thor Odinson)
- **Average Energy Output**: 1,494.49
- **High Risk Mission Count**: 2
- **Peak Energy Output**: 1,799

**Query**: See `sql/analytics_queries.sql` lines 12-42

---

### Challenge Query 2: Reliability
**Question:** Which hero has participated in the most successful missions, and what is their average stress level?

**Answer:**
- **Hero**: Spider-Man (Peter Parker)
- **Successful Mission Count**: 3
- **Average Stress Level**: 54.68
- **Peak Stress Level**: 74
- **Average Heart Rate**: 98.08 bpm

**Query**: See `sql/analytics_queries.sql` lines 69-97

---

## Evaluation Criteria

### Modern Tooling
- **Orchestration**: Apache Airflow 2.8
- **Processing**: Pandas for data transformations
- **Storage**: PostgreSQL 15 with Star Schema design

### Code Quality
- **Modular**: Each task is a separate function
- **DRY Principle**: Reusable quarantine function, shared connection logic
- **Type Safety**: Consistent data types across pipeline

### Idempotency
- **Staging**: TRUNCATE before each load
- **Dimensions**: UPSERT (`ON CONFLICT DO UPDATE`)
- **Facts**: DELETE existing + INSERT new
- Safe to re-run without creating duplicates

### Data Quality
- **Validation**: Primary key NOT NULL checks
- **Quarantine**: Bad records isolated to `staging.quarantine`
- **Standardization**: Hero names cleaned with INITCAP + regex
- **Normalization**: All timestamps converted to UTC
- **Aggregation**: Biometrics downsampled from 10s to 1min intervals

---

## Bonus Enhancements

### 1. Backfill Capability

The pipeline supports reprocessing historical data when transformation logic changes:

```bash
# Full date range
docker exec heroes-airflow-scheduler-1 \
  airflow dags backfill cerebro_restore_pipeline \
  --start-date 2024-01-01 --end-date 2024-12-31

# Specific tasks only
docker exec heroes-airflow-scheduler-1 \
  airflow tasks clear cerebro_restore_pipeline \
  --task-regex "transform_.*" \
  --start-date 2024-01-01 --end-date 2024-12-31
```

**Via Airflow UI:**
1. Navigate to `cerebro_restore_pipeline` DAG
2. Select date range in Calendar/Grid view
3. Click tasks → Clear
4. Choose options (Past, Future, Upstream, Downstream)
5. Tasks automatically re-queue and re-run

**Why it's safe:** Idempotent design prevents duplicates, staging preserves audit trail.

---

### 2. Partitioning Strategy for Petabyte-Scale

For petabyte-scale data, the architecture would evolve as follows:

**1. Partitioning**
- Partition `fact_biometrics` by month (RANGE partitioning on `timestamp_minute`)
- Enables query pruning and parallel processing
- Simplifies archival (drop old partitions)

**2. Distributed Processing**
- Replace Pandas with Apache Spark for parallel data processing
- Read/write Parquet files from S3/HDFS
- Horizontal scaling by adding worker nodes

**3. Columnar Storage**
- Migrate to Snowflake, Redshift, or Databricks
- Columnar compression (5-10x storage savings)
- Clustering on frequently queried columns (mission_key, timestamp)

**4. Incremental Loading**
- Process only new/changed data using watermarks
- Reduces processing time from hours to minutes

**5. Query Optimization**
- Materialized views for pre-aggregated metrics
- Result caching for frequent queries
- Query hints and statistics for the optimizer

---

## Summary Statistics

After pipeline completion:
- **Heroes**: 8 unique (deduplicated from 13 raw records)
- **Missions**: 10
- **Mission-Hero Relationships**: 25
- **Biometric Facts**: 4,065 (aggregated from ~24,000 raw readings)
- **Quarantined Records**: 0 (all data passed quality checks)

