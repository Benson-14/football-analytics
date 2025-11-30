#!/bin/bash
# Superset initialization script
# This runs when Superset container starts

set -e

echo "Initializing Superset database..."
superset db upgrade

echo "Creating admin user..."
superset fab create-admin \
    --username admin \
    --firstname Admin \
    --lastname User \
    --email admin@superset.com \
    --password admin || true

echo "Initializing Superset..."
superset init

echo "Loading football data into DuckDB..."
python /app/pythonpath/setup_superset_data.py || echo "Data already loaded or MinIO not ready yet"

echo "Starting Superset..."
superset run -h 0.0.0.0 -p 8088 --with-threads --reload
