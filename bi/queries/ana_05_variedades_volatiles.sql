-- Analysis · Variedades más volátiles (coeficiente de variación %, mínimo 5 observaciones)
SELECT
    v.variedad_nombre AS variedad,
    ROUND((STDDEV_SAMP(f.precio_ref) / NULLIF(AVG(f.precio_ref), 0) * 100)::numeric, 2) AS coef_variacion_pct,
    ROUND(AVG(f.precio_ref)::numeric, 2) AS precio_promedio,
    COUNT(*) AS observaciones
FROM dw.fact_precio_uva f
JOIN dw.dim_tiempo t   ON t.fecha_key = f.fecha_key
JOIN dw.dim_region r   ON r.region_key = f.region_key
JOIN dw.dim_variedad v ON v.variedad_key = f.variedad_key
WHERE f.precio_ref IS NOT NULL
  AND NOT f.es_atipico
  [[AND t.anio::text = {{anio}}]]
  [[AND r.region_nombre ILIKE '%' || {{region}} || '%']]
  [[AND v.variedad_nombre ILIKE '%' || {{variedad}} || '%']]
GROUP BY v.variedad_nombre
HAVING COUNT(*) >= 5 AND AVG(f.precio_ref) > 0
ORDER BY coef_variacion_pct DESC
LIMIT 15;
