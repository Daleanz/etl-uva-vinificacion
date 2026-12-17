-- Analysis · Comparación de precio en semanas ISO con feriado vs sin feriado
WITH semana AS (
    SELECT anio_iso, semana_iso, BOOL_OR(es_feriado) AS tiene_feriado
    FROM dw.dim_tiempo
    GROUP BY anio_iso, semana_iso
)
SELECT
    t.anio_iso::text AS anio,
    CASE WHEN s.tiene_feriado THEN 'Semana con feriado' ELSE 'Semana sin feriado' END AS tipo_semana,
    ROUND(AVG(f.precio_ref)::numeric, 2) AS precio_promedio,
    COUNT(*) AS observaciones
FROM dw.fact_precio_uva f
JOIN dw.dim_tiempo t   ON t.fecha_key = f.fecha_key
JOIN semana s          ON s.anio_iso = t.anio_iso AND s.semana_iso = t.semana_iso
JOIN dw.dim_region r   ON r.region_key = f.region_key
JOIN dw.dim_variedad v ON v.variedad_key = f.variedad_key
WHERE f.precio_ref IS NOT NULL
  AND NOT f.es_atipico
  [[AND t.anio::text = {{anio}}]]
  [[AND r.region_nombre ILIKE '%' || {{region}} || '%']]
  [[AND v.variedad_nombre ILIKE '%' || {{variedad}} || '%']]
GROUP BY t.anio_iso, s.tiene_feriado
ORDER BY anio, tipo_semana DESC;
