#!/bin/bash
# Se ejecuta solo la primera vez que se crea el volumen de PostgreSQL (despues de 01-init.sh).
# Crea la base de metadatos para Metabase y el usuario de solo lectura "bi_reader".
set -euo pipefail

BI_PASS="${BI_READER_PASSWORD:-bi_reader_default}"

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname postgres <<-EOSQL
    CREATE DATABASE metabase;
EOSQL

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname dw -v bi_pass="$BI_PASS" <<-EOSQL
    DROP ROLE IF EXISTS bi_reader;
    CREATE ROLE bi_reader LOGIN PASSWORD :'bi_pass';

    GRANT CONNECT ON DATABASE dw TO bi_reader;
    GRANT USAGE ON SCHEMA raw, staging, dw, mart, audit TO bi_reader;
    GRANT SELECT ON ALL TABLES IN SCHEMA raw, staging, dw, mart, audit TO bi_reader;

    -- Permite que bi_reader siga leyendo tablas recreadas con DROP+CREATE (ej. mart.kpi_05_efecto_feriado)
    ALTER DEFAULT PRIVILEGES IN SCHEMA raw, staging, dw, mart, audit
        GRANT SELECT ON TABLES TO bi_reader;
EOSQL