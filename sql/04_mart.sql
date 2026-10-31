-- =====================================================================
-- MART: tablas de indicadores de gestion (las llena dag_indicadores)
-- =====================================================================
CREATE TABLE IF NOT EXISTS mart.kpi_01_precio_variedad_anio (
    anio INT, variedad TEXT, unidad TEXT, n_registros INT,
    precio_prom NUMERIC(14,2), precio_min NUMERIC(14,2), precio_max NUMERIC(14,2),
    representativo TEXT, calculado_en TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS mart.kpi_02_variacion_interanual (
    anio INT, variedad TEXT, unidad TEXT, precio_prom NUMERIC(14,2),
    precio_prom_anio_ant NUMERIC(14,2), variacion_pct NUMERIC(10,2), estado TEXT,
    calculado_en TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS mart.kpi_03_indice_regional (
    anio INT, region TEXT, orden_norte_sur INT, unidad TEXT,
    precio_prom_region NUMERIC(14,2), precio_prom_nacional NUMERIC(14,2),
    indice_vs_nacional NUMERIC(10,2), estado TEXT,
    calculado_en TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS mart.kpi_04_dispersion_variedad (
    anio INT, variedad TEXT, unidad TEXT, n_registros INT,
    precio_prom NUMERIC(14,2), desv_est NUMERIC(14,2), coef_variacion_pct NUMERIC(10,2),
    estado TEXT, calculado_en TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS mart.kpi_05_efecto_feriado (
    anio_iso INT, unidad TEXT,
    n_obs_con_feriado INT, precio_prom_con_feriado NUMERIC(14,2),
    n_obs_sin_feriado INT, precio_prom_sin_feriado NUMERIC(14,2),
    diferencia_pct NUMERIC(10,2), estado TEXT,
    calculado_en TIMESTAMPTZ NOT NULL DEFAULT now()
);
