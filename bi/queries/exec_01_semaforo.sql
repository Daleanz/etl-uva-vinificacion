-- Dashboard · Semáforo ejecutivo de los 5 KPIs (último año con datos comparables)
-- Devuelve 0 filas si mart está vacío (estado inicial antes de ejecutar el ETL).
WITH ult_anio AS (
    SELECT MAX(anio) AS anio
    FROM mart.kpi_01_precio_variedad_anio
),
k1 AS (
    SELECT
        'KPI 1 · Precio promedio ponderado'::text AS indicador,
        u.anio::text AS periodo,
        CONCAT(
            ROUND(SUM(k.precio_prom * k.n_registros) / NULLIF(SUM(k.n_registros), 0), 0),
            ' $/kg (',
            ROUND(100.0 * SUM(CASE WHEN k.representativo = 'SI' THEN k.n_registros ELSE 0 END) / NULLIF(SUM(k.n_registros), 0), 1),
            ' % obs. representativas)'
        ) AS valor_actual,
        'Representatividad >= 80 % de las observaciones'::text AS meta,
        CASE
            WHEN 100.0 * SUM(CASE WHEN k.representativo = 'SI' THEN k.n_registros ELSE 0 END) / NULLIF(SUM(k.n_registros), 0) >= 80
                THEN 'VERDE · Cumple'
            WHEN 100.0 * SUM(CASE WHEN k.representativo = 'SI' THEN k.n_registros ELSE 0 END) / NULLIF(SUM(k.n_registros), 0) >= 50
                THEN 'AMARILLO · Atencion'
            ELSE 'ROJO · Fuera de meta'
        END AS estado,
        'Gerente Comercial'::text AS responsable,
        1 AS orden
    FROM mart.kpi_01_precio_variedad_anio k
    JOIN ult_anio u ON k.anio = u.anio
    GROUP BY u.anio
    HAVING COUNT(*) > 0
),
k2 AS (
    SELECT
        'KPI 2 · Variedades con variacion interanual > 15 %'::text AS indicador,
        u.anio::text AS periodo,
        CONCAT(
            ROUND(100.0 * COUNT(*) FILTER (WHERE k.estado = 'ALERTA') / NULLIF(COUNT(*), 0), 1),
            ' % de variedades en alerta (',
            COUNT(*) FILTER (WHERE k.estado = 'ALERTA'), '/', COUNT(*), ')'
        ) AS valor_actual,
        '<= 25 % de variedades en alerta'::text AS meta,
        CASE
            WHEN 100.0 * COUNT(*) FILTER (WHERE k.estado = 'ALERTA') / NULLIF(COUNT(*), 0) <= 25
                THEN 'VERDE · Cumple'
            WHEN 100.0 * COUNT(*) FILTER (WHERE k.estado = 'ALERTA') / NULLIF(COUNT(*), 0) <= 50
                THEN 'AMARILLO · Atencion'
            ELSE 'ROJO · Fuera de meta'
        END AS estado,
        'Gerente Comercial'::text AS responsable,
        2 AS orden
    FROM mart.kpi_02_variacion_interanual k
    JOIN ult_anio u ON k.anio = u.anio
    WHERE k.estado IN ('OK', 'ALERTA')
    GROUP BY u.anio
    HAVING COUNT(*) > 0
),
k3 AS (
    SELECT
        'KPI 3 · Regiones fuera del rango 90-110 del indice'::text AS indicador,
        u.anio::text AS periodo,
        CONCAT(
            ROUND(100.0 * COUNT(*) FILTER (WHERE k.estado = 'FUERA DE UMBRAL') / NULLIF(COUNT(*), 0), 1),
            ' % de regiones fuera de umbral (',
            COUNT(*) FILTER (WHERE k.estado = 'FUERA DE UMBRAL'), '/', COUNT(*), ')'
        ) AS valor_actual,
        '<= 25 % de regiones fuera de umbral'::text AS meta,
        CASE
            WHEN 100.0 * COUNT(*) FILTER (WHERE k.estado = 'FUERA DE UMBRAL') / NULLIF(COUNT(*), 0) <= 25
                THEN 'VERDE · Cumple'
            WHEN 100.0 * COUNT(*) FILTER (WHERE k.estado = 'FUERA DE UMBRAL') / NULLIF(COUNT(*), 0) <= 50
                THEN 'AMARILLO · Atencion'
            ELSE 'ROJO · Fuera de meta'
        END AS estado,
        'Encargado de Compras'::text AS responsable,
        3 AS orden
    FROM mart.kpi_03_indice_regional k
    JOIN ult_anio u ON k.anio = u.anio
    GROUP BY u.anio
    HAVING COUNT(*) > 0
),
k4 AS (
    SELECT
        'KPI 4 · Variedades volatiles (CV > 20 %)'::text AS indicador,
        u.anio::text AS periodo,
        CONCAT(
            ROUND(100.0 * COUNT(*) FILTER (WHERE k.estado = 'VOLATIL') / NULLIF(COUNT(*), 0), 1),
            ' % de variedades volatiles (',
            COUNT(*) FILTER (WHERE k.estado = 'VOLATIL'), '/', COUNT(*), ')'
        ) AS valor_actual,
        '<= 25 % de variedades volatiles'::text AS meta,
        CASE
            WHEN 100.0 * COUNT(*) FILTER (WHERE k.estado = 'VOLATIL') / NULLIF(COUNT(*), 0) <= 25
                THEN 'VERDE · Cumple'
            WHEN 100.0 * COUNT(*) FILTER (WHERE k.estado = 'VOLATIL') / NULLIF(COUNT(*), 0) <= 50
                THEN 'AMARILLO · Atencion'
            ELSE 'ROJO · Fuera de meta'
        END AS estado,
        'Analista de Mercado'::text AS responsable,
        4 AS orden
    FROM mart.kpi_04_dispersion_variedad k
    JOIN ult_anio u ON k.anio = u.anio
    WHERE k.estado IN ('ESTABLE', 'VOLATIL')
    GROUP BY u.anio
    HAVING COUNT(*) > 0
),
k5 AS (
    SELECT
        'KPI 5 · Efecto feriado (semanas con vs sin feriado)'::text AS indicador,
        k.anio_iso::text AS periodo,
        CASE
            WHEN k.diferencia_pct IS NULL THEN CONCAT('Sin datos comparables (', COALESCE(k.n_obs_con_feriado, 0), ' obs.)')
            ELSE CONCAT(k.diferencia_pct, ' % dif. (', COALESCE(k.n_obs_con_feriado, 0), ' obs. con feriado)')
        END AS valor_actual,
        'Sin efecto si |dif.| <= 5 % (min. 10 obs. con feriado)'::text AS meta,
        CASE
            WHEN COALESCE(k.n_obs_con_feriado, 0) < 10 OR k.diferencia_pct IS NULL
                THEN 'GRIS · Datos insuficientes'
            WHEN ABS(k.diferencia_pct) <= 5
                THEN 'VERDE · Sin efecto'
            WHEN ABS(k.diferencia_pct) <= 15
                THEN 'AMARILLO · Atencion'
            ELSE 'ROJO · Fuera de meta'
        END AS estado,
        'Analista de Mercado'::text AS responsable,
        5 AS orden
    FROM mart.kpi_05_efecto_feriado k
    JOIN ult_anio u ON k.anio_iso = u.anio
    LIMIT 1
)
SELECT indicador, periodo, valor_actual, meta, estado, responsable
FROM (
    SELECT * FROM k1
    UNION ALL SELECT * FROM k2
    UNION ALL SELECT * FROM k3
    UNION ALL SELECT * FROM k4
    UNION ALL SELECT * FROM k5
) t
ORDER BY orden;
