#!/bin/bash
# Setup Airflow connection to PostgreSQL Data Warehouse

echo "Setting up Airflow connection to Data Warehouse..."

# Wait for Airflow to be ready
echo "Waiting for Airflow to be ready..."
sleep 10

# Create connection using Airflow CLI
docker exec heroes-airflow-scheduler-1 airflow connections add \
  'datawarehouse' \
  --conn-type 'postgres' \
  --conn-host 'postgres' \
  --conn-schema 'datawarehouse' \
  --conn-login 'dwuser' \
  --conn-password 'dwpassword' \
  --conn-port '5432' 2>/dev/null

if [ $? -eq 0 ]; then
    echo "Connection 'datawarehouse' created successfully!"
else
    echo "Connection might already exist. Updating..."
    docker exec heroes-airflow-scheduler-1 airflow connections delete 'datawarehouse' 2>/dev/null
    docker exec heroes-airflow-scheduler-1 airflow connections add \
      'datawarehouse' \
      --conn-type 'postgres' \
      --conn-host 'postgres' \
      --conn-schema 'datawarehouse' \
      --conn-login 'dwuser' \
      --conn-password 'dwpassword' \
      --conn-port '5432'
    echo "Connection updated!"
fi

echo ""
echo "Setup complete! You can now run the pipeline."
echo "   Trigger DAG: make trigger-dag"
echo "   Or visit: http://localhost:8080"

