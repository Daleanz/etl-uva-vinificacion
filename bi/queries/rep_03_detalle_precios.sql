-- Reporting · Detalle de registros de precio (exportable a CSV/XLSX/JSON)
SELECT
    t.fecha,
    t.anio::text AS anio,
    r.region_nombre AS region,
    f.comuna,
    p.poder_comprador_nombre AS poder_comprador,
    v.variedad_nombre AS variedad,
    f.unidad,
    f.precio_min,
    f.precio_max,
    f.precio_prom,
    f.precio_ref,
    f.rango_precio,
    f.es_atipico,
    t.es_feriado,
    t.nombre_feriado
FROM dw.fact_precio_uva f
JOIN dw.dim_tiempo t          ON t.fecha_key = f.fecha_key
JOIN dw.dim_region r          ON r.region_key = f.region_key
JOIN dw.dim_variedad v        ON v.variedad_key = f.variedad_key
JOIN dw.dim_poder_comprador p ON p.poder_comprador_key = f.poder_comprador_key
WHERE 1 = 1
  [[AND t.anio::text = {{anio}}]]
  [[AND r.region_nombre ILIKE '%' || {{region}} || '%']]
  [[AND v.variedad_nombre ILIKE '%' || {{variedad}} || '%']]
ORDER BY t.fecha DESC, r.orden_norte_sur, v.variedad_nombre
LIMIT 2000;
