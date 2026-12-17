-- Reporting · Auditoría de cargas del ETL (audit.etl_audit)
SELECT
    inicio,
    dag_id,
    tarea,
    tabla_destino,
    filas_leidas,
    filas_cargadas,
    filas_rechazadas,
    pct_nulos,
    duracion_seg,
    estado,
    LEFT(mensaje, 180) AS mensaje
FROM audit.etl_audit
ORDER BY audit_id DESC
LIMIT 100;
