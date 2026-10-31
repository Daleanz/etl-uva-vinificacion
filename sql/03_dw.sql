-- =====================================================================
-- DW: modelo dimensional (estrella)
--   Hechos: dw.fact_precio_uva
--   Dimensiones: dim_tiempo, dim_region, dim_variedad, dim_poder_comprador
-- =====================================================================
CREATE TABLE IF NOT EXISTS dw.dim_tiempo (
    fecha_key        INT      PRIMARY KEY,          -- YYYYMMDD
    fecha            DATE     NOT NULL UNIQUE,
    anio             INT      NOT NULL,
    anio_iso         INT      NOT NULL,
    trimestre        INT      NOT NULL,
    mes              INT      NOT NULL,
    nombre_mes       TEXT     NOT NULL,
    semana_iso       INT      NOT NULL,
    dia_semana       INT      NOT NULL,             -- 1 = lunes ... 7 = domingo
    nombre_dia       TEXT     NOT NULL,
    es_fin_de_semana BOOLEAN  NOT NULL,
    es_feriado       BOOLEAN  NOT NULL DEFAULT FALSE,  -- lo actualiza dag_feriados
    nombre_feriado   TEXT
);

INSERT INTO dw.dim_tiempo (fecha_key, fecha, anio, anio_iso, trimestre, mes, nombre_mes,
                           semana_iso, dia_semana, nombre_dia, es_fin_de_semana)
SELECT to_char(d, 'YYYYMMDD')::int,
       d::date,
       EXTRACT(YEAR    FROM d)::int,
       EXTRACT(ISOYEAR FROM d)::int,
       EXTRACT(QUARTER FROM d)::int,
       EXTRACT(MONTH   FROM d)::int,
       (ARRAY['Enero','Febrero','Marzo','Abril','Mayo','Junio','Julio','Agosto',
              'Septiembre','Octubre','Noviembre','Diciembre'])[EXTRACT(MONTH FROM d)::int],
       EXTRACT(WEEK    FROM d)::int,
       EXTRACT(ISODOW  FROM d)::int,
       (ARRAY['Lunes','Martes','Miercoles','Jueves','Viernes','Sabado','Domingo'])[EXTRACT(ISODOW FROM d)::int],
       EXTRACT(ISODOW  FROM d)::int IN (6, 7)
FROM generate_series('2015-01-01'::date, '2035-12-31'::date, interval '1 day') AS g(d)
ON CONFLICT (fecha_key) DO NOTHING;

CREATE TABLE IF NOT EXISTS dw.dim_region (
    region_key      SERIAL  PRIMARY KEY,
    region_codigo   TEXT    NOT NULL UNIQUE,
    region_nombre   TEXT    NOT NULL,
    orden_norte_sur INT     NOT NULL DEFAULT 99
);

CREATE TABLE IF NOT EXISTS dw.dim_variedad (
    variedad_key    SERIAL  PRIMARY KEY,
    variedad_nombre TEXT    NOT NULL UNIQUE
);

CREATE TABLE IF NOT EXISTS dw.dim_poder_comprador (
    poder_comprador_key    SERIAL PRIMARY KEY,
    poder_comprador_nombre TEXT   NOT NULL UNIQUE
);

CREATE TABLE IF NOT EXISTS dw.fact_precio_uva (
    precio_key          BIGSERIAL PRIMARY KEY,
    row_hash            CHAR(32)  NOT NULL UNIQUE,   -- garantiza carga idempotente
    fecha_key           INT       NOT NULL REFERENCES dw.dim_tiempo (fecha_key),
    region_key          INT       NOT NULL REFERENCES dw.dim_region (region_key),
    variedad_key        INT       NOT NULL REFERENCES dw.dim_variedad (variedad_key),
    poder_comprador_key INT       NOT NULL REFERENCES dw.dim_poder_comprador (poder_comprador_key),
    comuna              TEXT,
    unidad              TEXT      NOT NULL,
    precio_min          NUMERIC(14,2),
    precio_max          NUMERIC(14,2),
    precio_prom         NUMERIC(14,2),
    precio_ref          NUMERIC(14,2),
    rango_precio        NUMERIC(14,2),
    es_atipico          BOOLEAN   NOT NULL DEFAULT FALSE,
    fuente_resource_id  TEXT,
    cargado_en          TIMESTAMPTZ NOT NULL DEFAULT now(),
    actualizado_en      TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_fact_fecha    ON dw.fact_precio_uva (fecha_key);
CREATE INDEX IF NOT EXISTS ix_fact_region   ON dw.fact_precio_uva (region_key);
CREATE INDEX IF NOT EXISTS ix_fact_variedad ON dw.fact_precio_uva (variedad_key);
