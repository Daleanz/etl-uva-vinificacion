-- Reporting · Conteo de filas por capa del pipeline (raw -> staging -> dw -> mart)
SELECT '1. raw.uva_odepa' AS tabla, COUNT(*) AS filas FROM raw.uva_odepa
UNION ALL SELECT '2. raw.feriados_api', COUNT(*) FROM raw.feriados_api
UNION ALL SELECT '3. staging.uva_precios', COUNT(*) FROM staging.uva_precios
UNION ALL SELECT '4. staging.feriados', COUNT(*) FROM staging.feriados
UNION ALL SELECT '5. staging.rechazos', COUNT(*) FROM staging.rechazos
UNION ALL SELECT '6. dw.fact_precio_uva', COUNT(*) FROM dw.fact_precio_uva
UNION ALL SELECT '7. dw.dim_region', COUNT(*) FROM dw.dim_region
UNION ALL SELECT '8. dw.dim_variedad', COUNT(*) FROM dw.dim_variedad
UNION ALL SELECT '9. dw.dim_poder_comprador', COUNT(*) FROM dw.dim_poder_comprador
UNION ALL SELECT '10. dw.dim_tiempo (feriados)', COUNT(*) FROM dw.dim_tiempo WHERE es_feriado
UNION ALL SELECT '11. mart.kpi_01_precio_variedad_anio', COUNT(*) FROM mart.kpi_01_precio_variedad_anio
UNION ALL SELECT '12. mart.kpi_02_variacion_interanual', COUNT(*) FROM mart.kpi_02_variacion_interanual
UNION ALL SELECT '13. mart.kpi_03_indice_regional', COUNT(*) FROM mart.kpi_03_indice_regional
UNION ALL SELECT '14. mart.kpi_04_dispersion_variedad', COUNT(*) FROM mart.kpi_04_dispersion_variedad
UNION ALL SELECT '15. mart.kpi_05_efecto_feriado', COUNT(*) FROM mart.kpi_05_efecto_feriado;
