#!/bin/bash
# Inicializa Airflow: migra la BD, crea el usuario admin, la Connection y las Variables (sin claves en el codigo).
set -euo pipefail
airflow db migrate

airflow users create --role Admin \
  --username "${AIRFLOW_ADMIN_USER}" --password "${AIRFLOW_ADMIN_PASSWORD}" \
  --firstname Admin --lastname Grupo --email admin@example.com || true

airflow connections delete dw_postgres >/dev/null 2>&1 || true
airflow connections add dw_postgres \
  --conn-uri "postgresql://postgres:${POSTGRES_PASSWORD}@postgres:5432/dw"

airflow variables import /opt/airflow/config/variables.json
echo ">> Airflow inicializado"
