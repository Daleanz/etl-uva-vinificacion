-- Dashboard · KPI 1: Precio promedio ponderado por año ($/kg)
SELECT
    anio::text AS anio,
    ROUND(SUM(precio_prom * n_registros) / NULLIF(SUM(n_registros), 0), 2) AS precio_promedio,
    SUM(n_registros) AS observaciones
FROM mart.kpi_01_precio_variedad_anio
GROUP BY anio
ORDER BY anio;
