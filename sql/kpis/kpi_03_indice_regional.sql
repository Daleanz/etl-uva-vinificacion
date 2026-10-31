-- KPI 3: Indice de precio regional (100 = promedio nacional del anio)
-- Umbral: indice entre 90 y 110 -> OK, si no FUERA DE UMBRAL
DELETE FROM mart.kpi_03_indice_regional;

INSERT INTO mart.kpi_03_indice_regional
    (anio, region, orden_norte_sur, unidad, precio_prom_region, precio_prom_nacional,
     indice_vs_nacional, estado)
WITH reg AS (
    SELECT t.anio, r.region_nombre, r.orden_norte_sur, f.unidad, AVG(f.precio_ref) AS p
    FROM dw.fact_precio_uva f
    JOIN dw.dim_tiempo t ON t.fecha_key = f.fecha_key
    JOIN dw.dim_region r ON r.region_key = f.region_key
    WHERE f.precio_ref IS NOT NULL AND NOT f.es_atipico
    GROUP BY t.anio, r.region_nombre, r.orden_norte_sur, f.unidad
),
nac AS (
    SELECT t.anio, f.unidad, AVG(f.precio_ref) AS p
    FROM dw.fact_precio_uva f
    JOIN dw.dim_tiempo t ON t.fecha_key = f.fecha_key
    WHERE f.precio_ref IS NOT NULL AND NOT f.es_atipico
    GROUP BY t.anio, f.unidad
)
SELECT reg.anio, reg.region_nombre, reg.orden_norte_sur, reg.unidad,
       ROUND(reg.p::numeric, 2),
       ROUND(nac.p::numeric, 2),
       ROUND((reg.p / NULLIF(nac.p, 0) * 100)::numeric, 2),
       CASE WHEN reg.p / NULLIF(nac.p, 0) * 100 BETWEEN 90 AND 110 THEN 'OK'
            ELSE 'FUERA DE UMBRAL' END
FROM reg
JOIN nac ON nac.anio = reg.anio AND nac.unidad = reg.unidad;
