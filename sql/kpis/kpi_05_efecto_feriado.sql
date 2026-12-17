-- KPI 5: Efecto feriado: precio promedio de las observaciones que caen en semanas ISO con feriado
--        vs. en semanas sin feriado.
-- Cruce entre fuentes: fact_precio_uva (Odepa/datos.gob.cl) y dim_tiempo.es_feriado (API de feriados)
-- Las columnas n_obs_* cuentan observaciones de precio (filas), no semanas.
-- Umbral: |diferencia| <= 5 -> SIN EFECTO, si no CON EFECTO
-- La tabla se recrea en cada ejecucion (cambio de nombres de columnas respecto de la version anterior).
DROP TABLE IF EXISTS mart.kpi_05_efecto_feriado;

CREATE TABLE mart.kpi_05_efecto_feriado (
    anio_iso INT, unidad TEXT,
    n_obs_con_feriado INT, precio_prom_con_feriado NUMERIC(14,2),
    n_obs_sin_feriado INT, precio_prom_sin_feriado NUMERIC(14,2),
    diferencia_pct NUMERIC(10,2), estado TEXT,
    calculado_en TIMESTAMPTZ NOT NULL DEFAULT now()
);

INSERT INTO mart.kpi_05_efecto_feriado
    (anio_iso, unidad, n_obs_con_feriado, precio_prom_con_feriado,
     n_obs_sin_feriado, precio_prom_sin_feriado, diferencia_pct, estado)
WITH semana AS (
    SELECT anio_iso, semana_iso, BOOL_OR(es_feriado) AS tiene_feriado
    FROM dw.dim_tiempo
    GROUP BY anio_iso, semana_iso
),
datos AS (
    SELECT t.anio_iso, f.unidad, s.tiene_feriado, f.precio_ref
    FROM dw.fact_precio_uva f
    JOIN dw.dim_tiempo t ON t.fecha_key = f.fecha_key
    JOIN semana s        ON s.anio_iso = t.anio_iso AND s.semana_iso = t.semana_iso
    WHERE f.precio_ref IS NOT NULL AND NOT f.es_atipico
),
agg AS (
    SELECT anio_iso, unidad,
           COUNT(*)        FILTER (WHERE tiene_feriado)     AS n_con,
           AVG(precio_ref) FILTER (WHERE tiene_feriado)     AS p_con,
           COUNT(*)        FILTER (WHERE NOT tiene_feriado) AS n_sin,
           AVG(precio_ref) FILTER (WHERE NOT tiene_feriado) AS p_sin
    FROM datos
    GROUP BY anio_iso, unidad
)
SELECT anio_iso, unidad,
       n_con, ROUND(p_con::numeric, 2),
       n_sin, ROUND(p_sin::numeric, 2),
       CASE WHEN p_con IS NULL OR p_sin IS NULL THEN NULL
            ELSE ROUND(((p_con / NULLIF(p_sin, 0) - 1) * 100)::numeric, 2) END,
       CASE WHEN p_con IS NULL OR p_sin IS NULL THEN 'SIN DATOS SUFICIENTES'
            WHEN ABS((p_con / NULLIF(p_sin, 0) - 1) * 100) <= 5 THEN 'SIN EFECTO'
            ELSE 'CON EFECTO' END
FROM agg;
