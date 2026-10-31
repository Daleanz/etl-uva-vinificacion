-- =====================================================================
-- Consultas para el apartado "Informacion de carga" del informe
-- Ejecutar en psql / DBeaver contra la base "dw"
-- =====================================================================

-- 1) Registros cargados por tabla (estado actual)
SELECT 'raw.uva_odepa' AS tabla, COUNT(*) AS filas FROM raw.uva_odepa
UNION ALL SELECT 'raw.feriados_api',        COUNT(*) FROM raw.feriados_api
UNION ALL SELECT 'staging.uva_precios',     COUNT(*) FROM staging.uva_precios
UNION ALL SELECT 'staging.feriados',        COUNT(*) FROM staging.feriados
UNION ALL SELECT 'staging.rechazos',        COUNT(*) FROM staging.rechazos
UNION ALL SELECT 'dw.fact_precio_uva',      COUNT(*) FROM dw.fact_precio_uva
UNION ALL SELECT 'dw.dim_region',           COUNT(*) FROM dw.dim_region
UNION ALL SELECT 'dw.dim_variedad',         COUNT(*) FROM dw.dim_variedad
UNION ALL SELECT 'dw.dim_poder_comprador',  COUNT(*) FROM dw.dim_poder_comprador
UNION ALL SELECT 'dw.dim_tiempo',           COUNT(*) FROM dw.dim_tiempo
ORDER BY 1;

-- 2) % de registros con errores y % de nulos por tabla y ejecucion (desde la auditoria)
SELECT dag_id, tabla_destino, filas_leidas, filas_cargadas, filas_rechazadas,
       pct_rechazo, pct_nulos, duracion_seg_total, inicio
FROM audit.v_carga_por_tabla
ORDER BY inicio DESC;

-- 3) Tiempo de ejecucion de cada DAG
SELECT * FROM audit.v_duracion_dag ORDER BY inicio DESC;

-- 4) Motivos de rechazo de la ultima ejecucion de dag_ckan_uva
--    (staging.rechazos es un registro por ejecucion: conserva el historial de cada run_id)
SELECT r.fuente, r.motivo, COUNT(*) AS filas
FROM staging.rechazos r
WHERE r.run_id = (SELECT run_id FROM audit.etl_audit
                   WHERE dag_id = 'dag_ckan_uva' AND tarea = 'transformar_a_staging' AND estado = 'EXITO'
                   ORDER BY fin DESC LIMIT 1)
GROUP BY r.fuente, r.motivo
ORDER BY filas DESC;

-- 5) Fallas y reintentos registrados (evidencia de tolerancia a fallas)
SELECT registrado_en, dag_id, task_id, map_index, intento, tipo, LEFT(error, 120) AS error
FROM audit.etl_fallas
ORDER BY registrado_en DESC;

-- 6) Historial completo de auditoria
SELECT audit_id, dag_id, tarea, intento, tabla_destino, filas_leidas, filas_cargadas,
       filas_rechazadas, pct_nulos, duracion_seg, estado, LEFT(mensaje, 100) AS mensaje
FROM audit.etl_audit
ORDER BY audit_id DESC;

-- 7) Resultados de los indicadores
SELECT * FROM mart.kpi_01_precio_variedad_anio     ORDER BY anio, variedad;
SELECT * FROM mart.kpi_02_variacion_interanual     ORDER BY variedad, anio;
SELECT * FROM mart.kpi_03_indice_regional          ORDER BY anio, orden_norte_sur;
SELECT * FROM mart.kpi_04_dispersion_variedad      ORDER BY anio, variedad;
SELECT * FROM mart.kpi_05_efecto_feriado           ORDER BY anio_iso;

-- 8) Prueba de idempotencia: ejecutar antes y despues de re-correr el DAG; el conteo no debe cambiar
SELECT COUNT(*) AS filas_fact, COUNT(DISTINCT row_hash) AS hashes_unicos FROM dw.fact_precio_uva;
