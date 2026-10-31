-- =====================================================================
-- RAW: respuesta de la API tal como llega + fecha/hora de extraccion
-- =====================================================================
CREATE TABLE IF NOT EXISTS raw.uva_odepa (
    raw_id        BIGSERIAL PRIMARY KEY,
    resource_id   TEXT        NOT NULL,
    resource_name TEXT,
    run_id        TEXT        NOT NULL,
    extraido_en   TIMESTAMPTZ NOT NULL DEFAULT now(),
    registro      JSONB       NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_raw_uva_run      ON raw.uva_odepa (run_id);
CREATE INDEX IF NOT EXISTS ix_raw_uva_resource ON raw.uva_odepa (resource_id);

CREATE TABLE IF NOT EXISTS raw.feriados_api (
    raw_id      BIGSERIAL PRIMARY KEY,
    anio        INT         NOT NULL,
    url         TEXT        NOT NULL,
    run_id      TEXT        NOT NULL,
    extraido_en TIMESTAMPTZ NOT NULL DEFAULT now(),
    payload     JSONB       NOT NULL
);
-- una fila por anio: recargar un anio reemplaza la fila (idempotente)
CREATE UNIQUE INDEX IF NOT EXISTS ux_raw_feriados_anio ON raw.feriados_api (anio);
CREATE INDEX IF NOT EXISTS ix_raw_feriados_run ON raw.feriados_api (run_id);

-- =====================================================================
-- STAGING: datos limpios, tipados y deduplicados
-- =====================================================================
CREATE TABLE IF NOT EXISTS staging.uva_precios (
    row_hash        CHAR(32)      PRIMARY KEY,   -- md5 de la clave natural (idempotencia)
    fecha           DATE          NOT NULL,
    anio            INT           NOT NULL,
    mes             INT           NOT NULL,
    semana_iso      INT           NOT NULL,
    region_codigo   TEXT          NOT NULL,
    region_nombre   TEXT          NOT NULL,
    region_orden    INT           NOT NULL,
    comuna          TEXT          NOT NULL,
    poder_comprador TEXT          NOT NULL,
    variedad        TEXT          NOT NULL,
    unidad          TEXT          NOT NULL,
    precio_min      NUMERIC(14,2),
    precio_max      NUMERIC(14,2),
    precio_prom     NUMERIC(14,2),
    precio_ref      NUMERIC(14,2),               -- campo calculado: precio de referencia
    rango_precio    NUMERIC(14,2),               -- campo calculado: max - min
    es_atipico      BOOLEAN       NOT NULL DEFAULT FALSE,
    atributos       JSONB,                       -- columnas de la fuente sin mapear
    resource_id     TEXT,
    cargado_en      TIMESTAMPTZ   NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_stg_uva_fecha ON staging.uva_precios (fecha);

CREATE TABLE IF NOT EXISTS staging.feriados (
    fecha         DATE PRIMARY KEY,
    anio          INT  NOT NULL,
    nombre        TEXT,
    tipo          TEXT,
    irrenunciable BOOLEAN,
    cargado_en    TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS staging.rechazos (
    rechazo_id    BIGSERIAL PRIMARY KEY,
    fuente        TEXT        NOT NULL,
    run_id        TEXT        NOT NULL,
    motivo        TEXT        NOT NULL,
    registro      JSONB,
    registrado_en TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_rechazos_run ON staging.rechazos (fuente, run_id);

-- =====================================================================
-- AUDIT: etl_audit (una fila por intento de tarea) y etl_fallas
-- =====================================================================
CREATE TABLE IF NOT EXISTS audit.etl_audit (
    audit_id         BIGSERIAL PRIMARY KEY,
    dag_id           TEXT        NOT NULL,
    run_id           TEXT        NOT NULL,
    tarea            TEXT        NOT NULL,
    intento          INT,
    tabla_destino    TEXT,
    filas_leidas     BIGINT,
    filas_cargadas   BIGINT,
    filas_rechazadas BIGINT,
    pct_nulos        NUMERIC(6,2),
    duracion_seg     NUMERIC(10,2),
    estado           TEXT        NOT NULL CHECK (estado IN ('EN_CURSO','EXITO','ERROR')),
    mensaje          TEXT,
    inicio           TIMESTAMPTZ NOT NULL DEFAULT now(),
    fin              TIMESTAMPTZ
);
CREATE INDEX IF NOT EXISTS ix_audit_run ON audit.etl_audit (dag_id, run_id);

CREATE TABLE IF NOT EXISTS audit.etl_fallas (
    falla_id      BIGSERIAL PRIMARY KEY,
    dag_id        TEXT        NOT NULL,
    run_id        TEXT        NOT NULL,
    task_id       TEXT        NOT NULL,
    map_index     INT,
    intento       INT,
    tipo          TEXT        NOT NULL CHECK (tipo IN ('REINTENTO','FALLA')),
    error         TEXT,
    registrado_en TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Vista: registros cargados, % rechazo, % nulos y tiempo por tabla y ejecucion
CREATE OR REPLACE VIEW audit.v_carga_por_tabla AS
SELECT dag_id, run_id, tabla_destino,
       SUM(filas_leidas)      AS filas_leidas,
       SUM(filas_cargadas)    AS filas_cargadas,
       SUM(filas_rechazadas)  AS filas_rechazadas,
       ROUND(100.0 * SUM(filas_rechazadas) / NULLIF(SUM(filas_leidas), 0), 2) AS pct_rechazo,
       ROUND(AVG(pct_nulos), 2)       AS pct_nulos,
       ROUND(SUM(duracion_seg), 2)    AS duracion_seg_total,
       MIN(inicio)                    AS inicio
FROM audit.etl_audit
WHERE estado = 'EXITO'
GROUP BY dag_id, run_id, tabla_destino;

-- Vista: duracion de cada DAG run (primer inicio -> ultimo fin)
CREATE OR REPLACE VIEW audit.v_duracion_dag AS
SELECT dag_id, run_id,
       MIN(inicio) AS inicio,
       MAX(fin)    AS fin,
       ROUND(EXTRACT(EPOCH FROM (MAX(fin) - MIN(inicio)))::numeric, 1) AS duracion_seg,
       COUNT(*) FILTER (WHERE estado = 'ERROR') AS intentos_con_error
FROM audit.etl_audit
GROUP BY dag_id, run_id;
