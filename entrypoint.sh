#!/bin/bash
# entrypoint.sh

# Exit on error
set -e

# Initialize the Airflow DB if not already initialized
airflow db init

# Create admin user if it doesn't exist
airflow users create \
    --username admin \
    --firstname Omer \
    --lastname Afzal \
    --role Admin \
    --email admin@example.com \
    --password admin || true

# Start webserver in background
airflow webserver &

# Start scheduler in foreground
airflow scheduler
