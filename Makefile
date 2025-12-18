.PHONY: help setup up down restart logs clean test query-heroes query-missions query-analytics

help: ## Show this help message
	@echo "Operation: Cerebro Restore - Available Commands"
	@echo "================================================"
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "\033[36m%-20s\033[0m %s\n", $$1, $$2}'

setup: ## Initial setup - create .env file
	@if [ ! -f .env ]; then \
		echo "Creating .env file..."; \
		echo "AIRFLOW_UID=50000" > .env; \
		echo "_AIRFLOW_WWW_USER_USERNAME=airflow" >> .env; \
		echo "_AIRFLOW_WWW_USER_PASSWORD=airflow" >> .env; \
	fi
	@echo "Setup complete"

up: ## Start all services
	@echo "Starting Operation: Cerebro Restore..."
	docker-compose up -d
	@echo ""
	@echo "Services started!"
	@echo "  Airflow UI: http://localhost:8080 (airflow/airflow)"
	@echo "  PostgreSQL: localhost:5432 (dwuser/dwpassword)"
	@echo ""
	@echo "Waiting for services to be healthy..."
	@sleep 10
	@docker-compose ps

down: ## Stop all services
	@echo "Stopping services..."
	docker-compose down
	@echo "Services stopped"

restart: down up ## Restart all services

logs: ## Show logs from all services
	docker-compose logs -f

logs-airflow: ## Show Airflow scheduler logs
	docker-compose logs -f airflow-scheduler

logs-postgres: ## Show PostgreSQL logs
	docker-compose logs -f postgres

clean: ## Stop services and remove volumes
	@echo "WARNING: This will delete all data. Continue? [y/N]"
	@read ans && [ $${ans:-N} = y ]
	docker-compose down -v
	@echo "All data cleaned"

status: ## Show service status
	@docker-compose ps

shell-airflow: ## Open bash shell in Airflow container
	docker exec -it $$(docker-compose ps -q airflow-webserver) bash

shell-postgres: ## Open psql shell in PostgreSQL
	docker exec -it $$(docker-compose ps -q postgres) psql -U dwuser -d datawarehouse

query-heroes: ## Query heroes dimension
	@docker exec -it $$(docker-compose ps -q postgres) psql -U dwuser -d datawarehouse \
		-c "SELECT * FROM dw.dim_heroes ORDER BY name;"

query-missions: ## Query missions dimension
	@docker exec -it $$(docker-compose ps -q postgres) psql -U dwuser -d datawarehouse \
		-c "SELECT mission_id, location, outcome, risk_level, structural_damage FROM dw.dim_missions ORDER BY timestamp_utc;"

query-hulk-factor: ## Run Challenge Query 1: Hulk Factor
	@echo "Challenge Query 1: The Hulk Factor"
	@echo "======================================"
	@docker exec -it $$(docker-compose ps -q postgres) psql -U dwuser -d datawarehouse \
		-c "WITH high_risk_missions AS (SELECT mission_key FROM dw.dim_missions WHERE risk_level = 'High Risk' AND structural_damage > 10000), hero_energy_high_risk AS (SELECT h.hero_id, h.name, h.alter_ego, AVG(fb.avg_energy_output) as avg_energy_output, COUNT(DISTINCT fb.mission_key) as high_risk_mission_count, MAX(fb.max_energy_output) as peak_energy_output FROM dw.fact_biometrics fb JOIN dw.dim_heroes h ON h.hero_key = fb.hero_key JOIN high_risk_missions hrm ON hrm.mission_key = fb.mission_key GROUP BY h.hero_id, h.name, h.alter_ego) SELECT hero_id, name, alter_ego, ROUND(avg_energy_output, 2) as avg_energy_output, high_risk_mission_count, peak_energy_output FROM hero_energy_high_risk ORDER BY avg_energy_output DESC LIMIT 1;"

query-reliability: ## Run Challenge Query 2: Reliability
	@echo "Challenge Query 2: Most Reliable Hero"
	@echo "========================================"
	@docker exec -it $$(docker-compose ps -q postgres) psql -U dwuser -d datawarehouse \
		-c "WITH hero_successful_missions AS (SELECT h.hero_id, h.name, h.alter_ego, COUNT(DISTINCT m.mission_key) as successful_mission_count, AVG(fb.avg_stress_level) as avg_stress_level, MAX(fb.max_stress_level) as peak_stress_level FROM dw.dim_heroes h JOIN dw.bridge_mission_hero bmh ON bmh.hero_key = h.hero_key JOIN dw.dim_missions m ON m.mission_key = bmh.mission_key LEFT JOIN dw.fact_biometrics fb ON fb.hero_key = h.hero_key AND fb.mission_key = m.mission_key WHERE m.outcome = 'Success' GROUP BY h.hero_id, h.name, h.alter_ego) SELECT hero_id, name, alter_ego, successful_mission_count, ROUND(avg_stress_level, 2) as avg_stress_level, peak_stress_level FROM hero_successful_missions ORDER BY successful_mission_count DESC, avg_stress_level ASC LIMIT 1;"

query-analytics: ## Run all analytics queries
	@docker cp sql/analytics_queries.sql $$(docker-compose ps -q postgres):/tmp/
	@docker exec -it $$(docker-compose ps -q postgres) psql -U dwuser -d datawarehouse -f /tmp/analytics_queries.sql

query-quarantine: ## Check quarantined records
	@echo "Quarantined Records"
	@echo "====================="
	@docker exec -it $$(docker-compose ps -q postgres) psql -U dwuser -d datawarehouse \
		-c "SELECT source_table, reason, COUNT(*) as count FROM staging.quarantine GROUP BY source_table, reason;"

trigger-dag: ## Trigger the Cerebro Restore pipeline
	@echo "Triggering cerebro_restore_pipeline..."
	docker exec $$(docker-compose ps -q airflow-scheduler) \
		airflow dags trigger cerebro_restore_pipeline
	@echo "DAG triggered! Check Airflow UI: http://localhost:8080"

test-dag: ## Test run the pipeline (dry run)
	@echo "Testing pipeline..."
	docker exec $$(docker-compose ps -q airflow-scheduler) \
		airflow dags test cerebro_restore_pipeline 2024-01-01

backfill: ## Backfill pipeline for date range (usage: make backfill START=2024-01-01 END=2024-01-31)
	@if [ -z "$(START)" ] || [ -z "$(END)" ]; then \
		echo "Usage: make backfill START=2024-01-01 END=2024-01-31"; \
		exit 1; \
	fi
	docker exec $$(docker-compose ps -q airflow-scheduler) \
		airflow dags backfill cerebro_restore_pipeline --start-date $(START) --end-date $(END)

stats: ## Show data warehouse statistics
	@echo "Data Warehouse Statistics"
	@echo "============================="
	@docker exec $$(docker-compose ps -q postgres) psql -U dwuser -d datawarehouse \
		-c "SELECT 'Heroes' as table_name, COUNT(*) as records FROM dw.dim_heroes UNION ALL SELECT 'Missions', COUNT(*) FROM dw.dim_missions UNION ALL SELECT 'Biometrics (aggregated)', COUNT(*) FROM dw.fact_biometrics UNION ALL SELECT 'Quarantined', COUNT(*) FROM staging.quarantine;"

all: setup up ## Setup and start everything
	@echo ""
	@echo "Operation: Cerebro Restore is ready!"
	@echo ""
	@echo "Next steps:"
	@echo "  1. Open Airflow UI: http://localhost:8080"
	@echo "  2. Login with airflow/airflow"
	@echo "  3. Add Postgres connection (see README.md)"
	@echo "  4. Trigger the pipeline!"
	@echo ""
	@echo "Or use: make trigger-dag"

