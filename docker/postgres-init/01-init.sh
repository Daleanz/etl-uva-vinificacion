#!/bin/bash
# Se ejecuta solo la primera vez que se crea el volumen de PostgreSQL.
set -e
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname postgres <<-EOSQL
    CREATE DATABASE airflow;
    CREATE DATABASE dw;
EOSQL
for f in /sql/01_schemas.sql /sql/02_raw_staging_audit.sql /sql/03_dw.sql /sql/04_mart.sql; do
    echo ">> Aplicando $f"
    psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname dw -f "$f"
done
