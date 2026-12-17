-- Dashboard · KPI 2: Porcentaje de variedades en alerta (|variación interanual| > 15 %) por año
SELECT
    anio::text AS anio,
    ROUND(100.0 * COUNT(*) FILTER (WHERE estado = 'ALERTA') / NULLIF(COUNT(*), 0), 1) AS pct_variedades_en_alerta,
    COUNT(*) FILTER (WHERE estado = 'ALERTA') AS variedades_alerta,
    COUNT(*) AS variedades_evaluadas
FROM mart.kpi_02_variacion_interanual
WHERE estado IN ('OK', 'ALERTA')
GROUP BY anio
ORDER BY anio;
