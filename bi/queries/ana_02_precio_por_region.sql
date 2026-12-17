-- Analysis · Precio promedio por región ordenado de norte a sur (sin atípicos)
SELECT
    r.region_nombre AS region,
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
GROUP BY r.region_nombre, r.orden_norte_sur
ORDER BY r.orden_norte_sur;
