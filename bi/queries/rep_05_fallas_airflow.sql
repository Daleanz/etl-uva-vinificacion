-- Reporting · Registro de fallas y reintentos de Airflow (audit.etl_fallas)
SELECT
    registrado_en,
    dag_id,
    task_id,
    intento,
    tipo,
    LEFT(error, 300) AS error
FROM audit.etl_fallas
ORDER BY registrado_en DESC
LIMIT 100;
