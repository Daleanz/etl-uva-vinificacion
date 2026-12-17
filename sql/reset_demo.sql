-- =====================================================================
-- Vaciado completo de capas para la demostracion en vivo (E3).
-- Conserva todos los esquemas, tablas, vistas y el calendario base
-- dw.dim_tiempo (2015-2035), limpiando unicamente las marcas de feriado.
-- Uso:
--   docker compose exec -T postgres psql -U postgres -d dw -f /sql/reset_demo.sql
-- =====================================================================
BEGIN;

TRUNCATE TABLE
    raw.uva_odepa,
    raw.feriados_api,
    staging.uva_precios,
    staging.feriados,
    staging.rechazos,
    dw.fact_precio_uva,
    dw.dim_region,
    dw.dim_variedad,
    dw.dim_poder_comprador,
    mart.kpi_01_precio_variedad_anio,
    mart.kpi_02_variacion_interanual,
    mart.kpi_03_indice_regional,
    mart.kpi_04_dispersion_variedad,
    mart.kpi_05_efecto_feriado,
    audit.etl_audit,
    audit.etl_fallas
RESTART IDENTITY CASCADE;

UPDATE dw.dim_tiempo
   SET es_feriado = FALSE,
       nombre_feriado = NULL
 WHERE es_feriado OR nombre_feriado IS NOT NULL;

COMMIT;
