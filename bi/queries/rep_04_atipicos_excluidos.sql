-- Reporting · Registros atípicos (regla IQR) excluidos del cálculo de KPIs
SELECT
    t.fecha,
    t.anio::text AS anio,
    r.region_nombre AS region,
    v.variedad_nombre AS variedad,
    p.poder_comprador_nombre AS poder_comprador,
    f.comuna,
    f.precio_ref,
    f.precio_min,
    f.precio_max,
    f.unidad
FROM dw.fact_precio_uva f
JOIN dw.dim_tiempo t          ON t.fecha_key = f.fecha_key
JOIN dw.dim_region r          ON r.region_key = f.region_key
JOIN dw.dim_variedad v        ON v.variedad_key = f.variedad_key
JOIN dw.dim_poder_comprador p ON p.poder_comprador_key = f.poder_comprador_key
WHERE f.es_atipico
  [[AND t.anio::text = {{anio}}]]
  [[AND r.region_nombre ILIKE '%' || {{region}} || '%']]
  [[AND v.variedad_nombre ILIKE '%' || {{variedad}} || '%']]
ORDER BY t.fecha DESC, r.orden_norte_sur;
