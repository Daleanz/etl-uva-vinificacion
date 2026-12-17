# ETL Precios de Uva para Vinificación (Odepa) + Feriados de Chile

Evaluación 2 – INF-522 (Sistemas de Gestión 2). ETL en **Python**, orquestado con **Apache Airflow**, hacia **PostgreSQL**.

| Fuente | API | Qué aporta |
|---|---|---|
| Odepa – *Precios de Uva para Vinificación* | datos.gob.cl (API CKAN, `datastore_search`, paginada) | Precios spot por fecha, región y variedad (un recurso CSV por año, 2020-2026) |
| Feriados de Chile | Nager.Date: `https://date.nager.at/api/v3/PublicHolidays/{anio}/CL` (configurable) | Días feriados legales → `dim_tiempo.es_feriado` |

**Campo de cruce:** la fecha (`fecha_key` en `dw.dim_tiempo`). **Pregunta de gestión:** ¿cómo evolucionan y varían los precios spot de la uva vinífera por variedad y región, y se ven afectados en semanas con feriados?

## 1. Puesta en marcha

Requisitos: Docker Desktop (o Docker + Compose).

```bash
cp .env.example .env          # edita .env y cambia los CAMBIAR_ME (solo letras y números)
docker compose up -d --build  # primera vez: tarda unos minutos
```
- Airflow: http://localhost:8080 (usuario/clave = `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD` de tu `.env`).
- PostgreSQL desde tu PC (DBeaver/psql): `localhost:5433`, base `dw`, usuario `postgres`.
- La primera vez se crean las bases `airflow` y `dw`, los esquemas y todas las tablas (`sql/01..04`), la Connection `dw_postgres` y las Variables (`config/variables.json`).
- Si cambias el DDL: `docker compose down -v` y vuelve a levantar (borra los datos).

### Antes de la primera ejecución: verifica la fuente
```bash
pip install requests pandas
python scripts/probe_ckan.py --repeticiones 5   # campos por año, total de filas, mapeo sugerido, estabilidad
python scripts/probe_feriados.py                # prueba la API de feriados
```
1. Si `probe_ckan.py` muestra un **mapeo** incorrecto (por ejemplo toma la columna de fecha equivocada), fíjalo en Airflow → Admin → Variables → `ckan_column_map`, p. ej. `{"fecha": "Fecha inicio", "precio_prom": "Precio promedio"}`.
2. Si la API de feriados no responde, cambia la Variable `feriados_url_template`; el parser acepta el formato de Nager.Date y el de apis.digital.gob.cl (hoy fuera de servicio).
3. Guarda las salidas de los scripts: son evidencia para "Selección y justificación de fuentes".

### Ejecutar
1. En la UI activa (despausa) los 3 DAGs: `dag_ckan_uva`, `dag_feriados`, `dag_indicadores`.
2. Dispara `dag_ckan_uva` y `dag_feriados` (▶ Trigger). Al terminar cada uno **dispara solo** `dag_indicadores`.
3. Revisa resultados con `sql/consultas_informe.sql`.

Pruebas offline de la transformación: `pip install pytest pandas requests && python -m pytest -q tests`

## 2. Arquitectura

```
API CKAN (Odepa) ──► dag_ckan_uva ──► raw.uva_odepa ──► staging.uva_precios ─┐
                                                                              ├─► dw (hechos + dimensiones) ─► mart.kpi_* (dag_indicadores)
API Feriados ───────► dag_feriados ─► raw.feriados_api ─► staging.feriados ───┘   (dim_tiempo.es_feriado)
                          └──────── ambos escriben en audit.etl_audit / audit.etl_fallas ────────┘
```

**Modelo dimensional (`dw`)**: `fact_precio_uva` (precios min/max/prom/ref, rango, bandera de atípico) con `dim_tiempo` (2015-2035, con `es_feriado`), `dim_region`, `dim_variedad`, `dim_poder_comprador`. DDL en `sql/03_dw.sql`.

## 3. DAGs y tolerancia a fallas

| DAG | Schedule (justificación) | Tareas |
|---|---|---|
| `dag_ckan_uva` | Lunes 06:00 — precios spot informados periódicamente; una corrida semanal evita sobrecargar la API | `validar_api` → `descubrir_recursos` → `extraer_raw` (1 tarea por año, en paralelo) → `transformar_a_staging` → `cargar_dw` → `disparar_indicadores` |
| `dag_feriados` | Día 1 de cada mes, 05:00 — los feriados legales casi nunca cambian | `validar_api` + `definir_anios` → `extraer_raw` (por año) → `transformar_a_staging` → `actualizar_dim_tiempo` → `disparar_indicadores` |
| `dag_indicadores` | Disparado por los dos anteriores (o manual) | `verificar_datos` → 5 tareas SQL (una por KPI, en paralelo) → `auditar_kpis` |

- **Reintentos con espera** (`retries=3`, backoff exponencial), **timeouts** (`execution_timeout` + timeouts HTTP), **validación previa** de la API, manejo de HTTP 429/5xx y paginación.
- **Aislamiento:** los DAGs de cada API son independientes; la falla de una no detiene la otra. Dentro de un DAG, si falla un año, los demás siguen (`none_failed_min_one_success`). `disparar_indicadores` usa `all_done`: los KPIs se recalculan con lo último cargado.
- **Idempotencia:** raw y staging se reemplazan por recurso (partición); dw se sincroniza con staging (elimina huérfanos y hace `INSERT ... ON CONFLICT (row_hash) DO UPDATE`); los KPIs hacen DELETE+INSERT en una transacción.
- **Recarga de un rango pasado:** *Trigger DAG w/ config* → `dag_ckan_uva`: `anios` (`"2024,2025"`), `fecha_desde`, `fecha_hasta`; `dag_feriados`: `anio_desde`, `anio_hasta`.
- **Auditoría:** `audit.etl_audit` (DAG, run_id, tarea, intento, tabla, filas leídas/cargadas/rechazadas, % nulos, duración, estado), `audit.etl_fallas` (callbacks `on_failure_callback` y `on_retry_callback`) y las vistas `audit.v_carga_por_tabla` y `audit.v_duracion_dag`. `staging.rechazos` guarda cada fila rechazada con su motivo (es un registro por ejecución).
- **Configuración fuera del código:** Connection `dw_postgres` y Variables de Airflow; claves solo en `.env` (que no se incluye en el zip).

### Demostración de falla controlada (para los 8 minutos)
1. *Trigger DAG w/ config* en `dag_ckan_uva` con `{"simular_falla": true}`.
2. Muestra `validar_api` en rojo → reintentos (≈2 min con los tiempos por defecto; para la demo baja `retry_delay` en `dag_ckan_uva.py`) → las tareas siguientes quedan `upstream_failed`.
3. Muestra que `dag_feriados` y `dag_indicadores` siguen funcionando, y la tabla `audit.etl_fallas`.
4. **Recuperación:** vuelve a lanzar con `{"simular_falla": false}` y muestra la carga completa. Otra opción: cambiar la Variable `ckan_base_url` por una URL incorrecta.

## 4. Indicadores de gestión (`mart`)

Todos excluyen valores atípicos (marcados en `fact_precio_uva.es_atipico`) y separan por `unidad` para no mezclar unidades. Las metas son propuestas del grupo: ajústenlas con su criterio.

| # | Nombre / tabla | Objetivo o decisión que apoya | Fórmula | Fuentes | Periodicidad | Meta / umbral |
|---|---|---|---|---|---|---|
| 1 | Precio promedio por variedad y año (`kpi_01`) | Referencia de precios para negociar compra/venta | `AVG(precio_ref)` por año, variedad y unidad | Odepa | Semanal (se recalcula con cada carga) | `representativo = SI` si hay ≥ 10 observaciones |
| 2 | Variación interanual (`kpi_02`; solo años consecutivos y mínimo 5 observaciones por año) | Detectar alzas/bajas bruscas entre temporadas | `(prom_año / prom_año_ant − 1) × 100` | Odepa | Semanal | `OK` si \|variación\| ≤ 15 %, si no `ALERTA` |
| 3 | Índice regional (`kpi_03`) | Identificar regiones con precios sobre/bajo el promedio nacional | `prom_región / prom_nacional × 100` | Odepa | Semanal | `OK` entre 90 y 110 |
| 4 | Dispersión por variedad (`kpi_04`; mínimo 5 observaciones) | Medir estabilidad/riesgo de precio por variedad | `STDDEV / AVG × 100` (coef. de variación) | Odepa | Semanal | `ESTABLE` si CV ≤ 20 % |
| 5 | Efecto feriado (`kpi_05`; las columnas `n_obs_*` cuentan observaciones de precio) | Ver si los precios informados cambian en semanas con feriado | `(prom_semana_con_feriado / prom_semana_sin_feriado − 1) × 100` | Odepa + API Feriados | Mensual/semanal | `SIN EFECTO` si \|dif.\| ≤ 5 % |

Cuidado al interpretar: el año en curso es parcial y los precios de uva son estacionales (vendimia), por eso conviene comparar temporadas completas.

## 5. Transformaciones (para el informe)

Renombrado a esquema canónico · conversión de fechas y números en formato chileno · normalización de textos (sin tildes, mayúsculas) · nulos → `SIN INFORMACION` y precios ≤ 0 → nulo · recodificación de región (texto/número → código, nombre, orden norte-sur) · duplicados **exactos** (fila completa idéntica, incluidos precio y observaciones; `row_hash`). Odepa publica varias ofertas distintas para el mismo comprador, variedad y fecha (precio fijo, pago en cuotas…): no son duplicados y se conservan todas · campos calculados (`anio`, `mes`, `semana_iso`, `precio_ref`, `rango_precio`) · atípicos por regla IQR (por región, variedad y unidad, mínimo 8 observaciones) · validaciones con rechazo y motivo (`fecha_invalida`, `fecha_fuera_de_rango`, `sin_precio`, `rango_invertido`).
Las columnas que no se reconocen quedan en `staging.uva_precios.atributos` (JSONB) y forman parte de la identidad de la fila, excepto las columnas de control (`actualiz|carga|modific`).

## 6. Estructura del proyecto

```
├── docker-compose.yml  Dockerfile  requirements.txt  .env.example
├── config/variables.json        Variables de Airflow (sin claves)
├── docker/                      init de Airflow y de PostgreSQL
├── dags/                        dag_ckan_uva.py · dag_feriados.py · dag_indicadores.py
├── etl/                         extracción, transformación, carga, auditoría, callbacks
├── sql/                         DDL (01-04), cargas al DW (etl/), KPIs (kpis/), consultas del informe
├── scripts/                     probe_ckan.py · probe_feriados.py
├── tests/                       pruebas offline de la transformación
├── docs/guia_informe_y_presentacion.md
└── evidencias/                  guarda aquí capturas y logs para el informe
```

## 7. Problemas frecuentes
- **`docker compose` pide variables:** falta crear `.env` (copiar de `.env.example`).
- **Error de permisos en `logs/` (Linux):** pon tu UID en `AIRFLOW_UID` (`id -u`).
- **El DAG no aparece:** revisa *Browse → DAG Import Errors* o `docker compose logs airflow-scheduler`.
- **`EsquemaInesperado`:** la fuente cambió de columnas → ajusta `ckan_column_map` (ver sección 1).
- **Scripts `.sh` fallan en Windows:** deben tener saltos de línea LF (el `.gitattributes` ya lo fuerza al clonar con git).
