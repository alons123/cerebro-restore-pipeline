# Operation: Cerebro Restore

A production-grade ETL pipeline that ingests fragmented hero data from multiple sources, performs data quality checks, and loads clean data into a Star Schema data warehouse.

## Quick Start

### 1. Generate Sample Data
```bash
python3 -m venv .venv
source .venv/bin/activate
pip install pandas pyarrow
python scripts/generate_sample_data.py
deactivate
```

### 2. Start Services
```bash
docker-compose up -d

# Wait ~60 seconds for initialization
docker-compose ps
```

### 3. Configure Airflow Connection

**Option A: Automated**
```bash
./scripts/setup_airflow_connection.sh
```

**Option B: Manual**
1. Open http://localhost:8081 (login: `airflow` / `airflow`)
2. Go to Admin → Connections → Add
3. Create connection:
   - **ID**: `datawarehouse`
   - **Type**: `Postgres`
   - **Host**: `postgres`
   - **Schema**: `datawarehouse`
   - **Login**: `dwuser`
   - **Password**: `dwpassword`
   - **Port**: `5432`

### 4. Run the Pipeline

In Airflow UI, trigger `cerebro_restore_pipeline` DAG

Pipeline completes in ~3 minutes.

### 5. View Results

Run challenge queries:
```bash
python view_results.py
```

## Useful Commands

```bash
# View services status
docker-compose ps

# View logs
docker-compose logs -f airflow-scheduler

# Database shell
docker exec -it heroes-postgres-1 psql -U dwuser -d datawarehouse

# Query warehouse
docker exec heroes-postgres-1 psql -U dwuser -d datawarehouse \
  -c "SELECT * FROM dw.dim_heroes;"

# Stop everything
docker-compose down

# Remove all data
docker-compose down -v
```

## Makefile Shortcuts

```bash
make up              # Start services
make trigger-dag     # Run pipeline
make stats           # View record counts
make query-hulk-factor      # Challenge query 1
make query-reliability      # Challenge query 2
make logs            # View logs
make down            # Stop services
make help            # Show all commands
```

## Troubleshooting

**Services not starting?**
```bash
docker-compose down && docker-compose up -d
```

**Connection error?**
- Verify Postgres is healthy: `docker-compose ps`
- Check connection in Airflow UI (Admin → Connections)

**Out of memory?**
- Docker Desktop → Settings → Resources → Memory: 4GB minimum

**Port 8081 in use?**
- Edit `docker-compose.yaml` and change port

## Project Structure

```
heroes/
├── dags/cerebro_restore_pipeline.py    # Main ETL pipeline (9 tasks)
├── sql/
│   ├── init_dw.sql                     # Star schema DDL
│   └── analytics_queries.sql           # Challenge queries
├── data/raw/                           # Sample datasets
├── ARCHITECTURE.md                     # System design
└── DELIVERABLES.md                     # Challenge answers & evaluation
```

## Technology Stack

- **Orchestration**: Apache Airflow 2.8
- **Database**: PostgreSQL 15
- **Processing**: Pandas
- **Containerization**: Docker Compose

## Documentation

- [ARCHITECTURE.md](ARCHITECTURE.md) - System design and data model
- [DELIVERABLES.md](DELIVERABLES.md) - Challenge query answers and evaluation criteria
