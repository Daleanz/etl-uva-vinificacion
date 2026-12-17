-- KPI 1: Precio promedio por variedad y anio (sin valores atipicos)
-- Fuente: dw.fact_precio_uva + dim_tiempo + dim_variedad
DELETE FROM mart.kpi_01_precio_variedad_anio;

INSERT INTO mart.kpi_01_precio_variedad_anio
    (anio, variedad, unidad, n_registros, precio_prom, precio_min, precio_max, representativo)
SELECT t.anio,
       v.variedad_nombre,
       f.unidad,
       COUNT(*),
       ROUND(AVG(f.precio_ref)::numeric, 2),
       ROUND(MIN(f.precio_ref)::numeric, 2),
       ROUND(MAX(f.precio_ref)::numeric, 2),
       CASE WHEN COUNT(*) >= 10 THEN 'SI' ELSE 'NO' END
FROM dw.fact_precio_uva f
JOIN dw.dim_tiempo t   ON t.fecha_key = f.fecha_key
JOIN dw.dim_variedad v ON v.variedad_key = f.variedad_key
WHERE f.precio_ref IS NOT NULL AND NOT f.es_atipico
GROUP BY t.anio, v.variedad_nombre, f.unidad;
