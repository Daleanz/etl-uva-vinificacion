-- KPI 4: Dispersion de precios por variedad (coeficiente de variacion)
-- Muestra minima: 5 observaciones. Umbral: CV <= 20 -> ESTABLE, si no VOLATIL
DELETE FROM mart.kpi_04_dispersion_variedad;

INSERT INTO mart.kpi_04_dispersion_variedad
    (anio, variedad, unidad, n_registros, precio_prom, desv_est, coef_variacion_pct, estado)
SELECT t.anio,
       v.variedad_nombre,
       f.unidad,
       COUNT(*),
       ROUND(AVG(f.precio_ref)::numeric, 2),
       ROUND(STDDEV_SAMP(f.precio_ref)::numeric, 2),
       ROUND((STDDEV_SAMP(f.precio_ref) / NULLIF(AVG(f.precio_ref), 0) * 100)::numeric, 2),
       CASE WHEN COUNT(*) < 5 THEN 'SIN DATOS SUFICIENTES'
            WHEN STDDEV_SAMP(f.precio_ref) / NULLIF(AVG(f.precio_ref), 0) * 100 <= 20 THEN 'ESTABLE'
            ELSE 'VOLATIL' END
FROM dw.fact_precio_uva f
JOIN dw.dim_tiempo t   ON t.fecha_key = f.fecha_key
JOIN dw.dim_variedad v ON v.variedad_key = f.variedad_key
WHERE f.precio_ref IS NOT NULL AND NOT f.es_atipico
GROUP BY t.anio, v.variedad_nombre, f.unidad;
