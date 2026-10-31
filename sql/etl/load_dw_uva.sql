-- Carga staging -> dw. Cada sentencia se separa con el marcador de abajo.
-- Es idempotente: dimensiones con ON CONFLICT DO NOTHING/UPDATE y hechos con UPSERT por row_hash.
-- Primero se eliminan hechos huerfanos (filas que ya no existen en staging, p. ej. un precio corregido en la fuente).
DELETE FROM dw.fact_precio_uva f
WHERE NOT EXISTS (SELECT 1 FROM staging.uva_precios s WHERE s.row_hash = f.row_hash);
-- @@
INSERT INTO dw.dim_region (region_codigo, region_nombre, orden_norte_sur)
SELECT DISTINCT region_codigo, region_nombre, region_orden
FROM staging.uva_precios
ON CONFLICT (region_codigo) DO UPDATE
   SET region_nombre = EXCLUDED.region_nombre,
       orden_norte_sur = EXCLUDED.orden_norte_sur;
-- @@
INSERT INTO dw.dim_variedad (variedad_nombre)
SELECT DISTINCT variedad FROM staging.uva_precios
ON CONFLICT (variedad_nombre) DO NOTHING;
-- @@
INSERT INTO dw.dim_poder_comprador (poder_comprador_nombre)
SELECT DISTINCT poder_comprador FROM staging.uva_precios
ON CONFLICT (poder_comprador_nombre) DO NOTHING;
-- @@
INSERT INTO dw.fact_precio_uva
    (row_hash, fecha_key, region_key, variedad_key, poder_comprador_key, comuna, unidad,
     precio_min, precio_max, precio_prom, precio_ref, rango_precio, es_atipico, fuente_resource_id)
SELECT s.row_hash, t.fecha_key, r.region_key, v.variedad_key, p.poder_comprador_key,
       s.comuna, s.unidad, s.precio_min, s.precio_max, s.precio_prom, s.precio_ref,
       s.rango_precio, s.es_atipico, s.resource_id
FROM staging.uva_precios s
JOIN dw.dim_tiempo t            ON t.fecha = s.fecha
JOIN dw.dim_region r            ON r.region_codigo = s.region_codigo
JOIN dw.dim_variedad v          ON v.variedad_nombre = s.variedad
JOIN dw.dim_poder_comprador p   ON p.poder_comprador_nombre = s.poder_comprador
ON CONFLICT (row_hash) DO UPDATE
   SET precio_min = EXCLUDED.precio_min,
       precio_max = EXCLUDED.precio_max,
       precio_prom = EXCLUDED.precio_prom,
       precio_ref = EXCLUDED.precio_ref,
       rango_precio = EXCLUDED.rango_precio,
       es_atipico = EXCLUDED.es_atipico,
       fuente_resource_id = EXCLUDED.fuente_resource_id,
       actualizado_en = now();
