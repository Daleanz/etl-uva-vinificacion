-- Dashboard · KPI 4: Porcentaje de variedades volátiles (CV > 20 %) por año
SELECT
    anio::text AS anio,
    ROUND(100.0 * COUNT(*) FILTER (WHERE estado = 'VOLATIL') / NULLIF(COUNT(*), 0), 1) AS pct_variedades_volatiles,
    COUNT(*) FILTER (WHERE estado = 'VOLATIL') AS variedades_volatiles,
    COUNT(*) AS variedades_evaluadas
FROM mart.kpi_04_dispersion_variedad
WHERE estado IN ('ESTABLE', 'VOLATIL')
GROUP BY anio
ORDER BY anio;
