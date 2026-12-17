-- Dashboard · KPI 5: Diferencia % del precio en semanas con feriado vs sin feriado por año
SELECT
    anio_iso::text AS anio,
    COALESCE(diferencia_pct, 0) AS diferencia_pct,
    n_obs_con_feriado,
    n_obs_sin_feriado,
    estado
FROM mart.kpi_05_efecto_feriado
ORDER BY anio_iso;
