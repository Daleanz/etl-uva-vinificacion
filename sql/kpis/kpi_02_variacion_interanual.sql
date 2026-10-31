-- KPI 2: Variacion porcentual interanual del precio promedio por variedad
-- Solo se compara entre anios consecutivos. Muestra minima: 5 observaciones en cada anio.
-- Umbral: |variacion| <= 15 -> OK, si no ALERTA
DELETE FROM mart.kpi_02_variacion_interanual;

INSERT INTO mart.kpi_02_variacion_interanual
    (anio, variedad, unidad, precio_prom, precio_prom_anio_ant, variacion_pct, estado)
WITH base AS (
    SELECT t.anio, v.variedad_nombre AS variedad, f.unidad,
           AVG(f.precio_ref) AS precio_prom, COUNT(*) AS n
    FROM dw.fact_precio_uva f
    JOIN dw.dim_tiempo t   ON t.fecha_key = f.fecha_key
    JOIN dw.dim_variedad v ON v.variedad_key = f.variedad_key
    WHERE f.precio_ref IS NOT NULL AND NOT f.es_atipico
    GROUP BY t.anio, v.variedad_nombre, f.unidad
),
con_lag AS (
    SELECT b.*,
           LAG(precio_prom) OVER (PARTITION BY variedad, unidad ORDER BY anio) AS prom_ant,
           LAG(n)           OVER (PARTITION BY variedad, unidad ORDER BY anio) AS n_ant,
           LAG(anio)        OVER (PARTITION BY variedad, unidad ORDER BY anio) AS anio_ant
    FROM base b
)
SELECT anio, variedad, unidad,
       ROUND(precio_prom::numeric, 2),
       CASE WHEN anio_ant = anio - 1 THEN ROUND(prom_ant::numeric, 2) END,
       CASE WHEN anio_ant = anio - 1
            THEN ROUND(((precio_prom / NULLIF(prom_ant, 0) - 1) * 100)::numeric, 2) END,
       CASE WHEN prom_ant IS NULL OR anio_ant <> anio - 1 THEN 'SIN BASE'
            WHEN n < 5 OR n_ant < 5 THEN 'MUESTRA INSUFICIENTE'
            WHEN ABS((precio_prom / NULLIF(prom_ant, 0) - 1) * 100) <= 15 THEN 'OK'
            ELSE 'ALERTA' END
FROM con_lag;
