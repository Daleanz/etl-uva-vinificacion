-- Dashboard · KPI 3: Índice de precio regional (año más reciente, 100 = promedio nacional)
WITH ult_anio AS (
    SELECT MAX(anio) AS anio FROM mart.kpi_03_indice_regional
)
SELECT
    k.region,
    k.indice_vs_nacional AS indice,
    k.precio_prom_region,
    k.precio_prom_nacional,
    k.estado,
    k.anio::text AS anio
FROM mart.kpi_03_indice_regional k
JOIN ult_anio u ON k.anio = u.anio
ORDER BY k.orden_norte_sur;
