"""
## dag_ckan_uva — ETL de "Precios de Uva para Vinificación" (Odepa, vía API CKAN de datos.gob.cl)

Flujo: validar_api -> descubrir_recursos -> extraer_raw (1 tarea por recurso/año, en paralelo)
       -> transformar_a_staging -> cargar_dw -> disparar_indicadores

* **Schedule**: lunes 06:00 (hora de Santiago). Odepa informa precios spot de forma periódica;
  una corrida semanal captura las novedades sin sobrecargar la API (ajustar según lo observado en `total`).
* **Idempotente**: raw y staging se reemplazan por recurso (partición); dw se sincroniza con staging (borra huérfanos + `ON CONFLICT (row_hash)`).
* **Recarga de un rango pasado**: Trigger DAG w/ config -> `anios` ("2024,2025") y/o `fecha_desde`/`fecha_hasta` (AAAA-MM-DD).
* **Falla controlada para la demo**: Trigger DAG w/ config -> `simular_falla = true` (usa una URL inexistente).
* Si un año falla en la extracción, los demás continúan (`none_failed_min_one_success`).
"""
from __future__ import annotations

import json
import re
from datetime import timedelta

import pendulum
from airflow.decorators import dag, task
from airflow.models.param import Param
from airflow.operators.trigger_dagrun import TriggerDagRunOperator

from etl import ckan, config, cargas, transform_uva
from etl.audit import Auditoria
from etl.callbacks import registrar_falla, registrar_reintento
from etl.db import transaccion

DAG_ID = "dag_ckan_uva"

DEFAULT_ARGS = {
    "owner": "grupo-etl",
    "retries": 3,
    "retry_delay": timedelta(seconds=20),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=2),
    "execution_timeout": timedelta(minutes=10),
    "on_failure_callback": registrar_falla,
    "on_retry_callback": registrar_reintento,
}


def _base_url(params) -> str:
    base = config.variable("ckan_base_url", "https://datos.gob.cl/api/3/action").rstrip("/")
    return config.romper_url(base) if params.get("simular_falla") else base


def _parse_anios(texto: str):
    return {int(a) for a in re.findall(r"\d{4}", texto or "")} or None


def _opcional(texto):
    texto = (texto or "").strip()
    return texto or None


@dag(
    dag_id=DAG_ID,
    description="ETL Odepa (precios de uva para vinificación) -> PostgreSQL",
    start_date=pendulum.datetime(2026, 10, 1, tz="America/Santiago"),
    schedule="0 6 * * 1",
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    params={
        "anios": Param(None, type=["null", "string"], description="Años a recargar, separados por coma (vacío = todos)"),
        "fecha_desde": Param(None, type=["null", "string"], description="AAAA-MM-DD (vacío = sin límite)"),
        "fecha_hasta": Param(None, type=["null", "string"], description="AAAA-MM-DD (vacío = sin límite)"),
        "simular_falla": Param(False, type="boolean", description="Demo: usar una URL incorrecta"),
    },
    tags=["etl", "ckan", "odepa", "uva"],
    doc_md=__doc__,
)
def dag_ckan_uva():
    @task(retries=3, retry_delay=timedelta(seconds=15))
    def validar_api(**context):
        """Validación previa: la API debe responder antes de extraer."""
        base = _base_url(context["params"])
        with Auditoria(DAG_ID, context["run_id"], "validar_api", "(api)", context["ti"].try_number) as aud:
            ckan.validar_api(base, timeout=config.variable_int("http_timeout_seg", 30))
            aud.resultado(mensaje="API OK")
        return "API OK"

    @task
    def descubrir_recursos(**context):
        """Ubica el dataset y lista sus recursos (un CSV por año) disponibles por API."""
        params = context["params"]
        base = _base_url(params)
        pkg = ckan.obtener_paquete(
            base,
            _opcional(config.variable("ckan_dataset_id", "")),
            config.variable("ckan_dataset_query", "Precios de Uva para Vinificación"),
            timeout=config.variable_int("http_timeout_seg", 30),
        )
        recursos = ckan.listar_recursos(pkg, _parse_anios(params.get("anios")))
        return recursos

    @task
    def extraer_raw(recurso: dict, **context):
        """Extrae un recurso con paginación y lo guarda tal cual en raw.uva_odepa (con fecha/hora)."""
        ti, run_id = context["ti"], context["run_id"]
        base = _base_url(context["params"])
        with Auditoria(DAG_ID, run_id, f"extraer_raw[{ti.map_index}]", "raw.uva_odepa", ti.try_number) as aud:
            registros, total = ckan.extraer_registros(
                base, recurso["id"],
                page_size=config.variable_int("ckan_page_size", 1000),
                timeout=config.variable_int("http_timeout_seg", 30),
            )
            with transaccion() as conn:
                n = cargas.cargar_raw_uva(conn, run_id, recurso, registros)
            aud.resultado(filas_leidas=len(registros), filas_cargadas=n,
                          mensaje=f"{recurso.get('name')} (total según API: {total})")
        return {"resource_id": recurso["id"], "filas": n}

    @task(trigger_rule="none_failed_min_one_success")
    def transformar_a_staging(**context):
        """raw -> staging: limpieza, validaciones de calidad, rechazos y upsert idempotente."""
        params, run_id, ti = context["params"], context["run_id"], context["ti"]
        with Auditoria(DAG_ID, run_id, "transformar_a_staging", "staging.uva_precios", ti.try_number) as aud:
            with transaccion() as conn:
                df_raw = cargas.leer_raw_uva(conn, run_id)
                if df_raw.empty:
                    raise ValueError("No hay datos en raw para esta ejecución")
                res = transform_uva.transformar(
                    df_raw,
                    mapeo_override=config.variable_json("ckan_column_map", {}),
                    fecha_desde=_opcional(params.get("fecha_desde")),
                    fecha_hasta=_opcional(params.get("fecha_hasta")),
                )
                ids = df_raw["_resource_id"].dropna().unique().tolist()
                n = cargas.reemplazar_staging_uva(conn, ids, res.ok)
                cargas.guardar_rechazos(conn, "uva", run_id, res.rechazados)
            m = res.metricas
            aud.resultado(filas_leidas=m["filas_leidas"], filas_cargadas=n, filas_rechazadas=m["filas_rechazadas"],
                          pct_nulos=m["pct_nulos"], mensaje=json.dumps(m, ensure_ascii=False, default=str)[:1900])
        return {k: m[k] for k in ("filas_leidas", "filas_validas", "filas_rechazadas", "duplicados_eliminados", "pct_nulos")}

    @task(trigger_rule="none_failed_min_one_success")
    def cargar_dw(**context):
        """staging -> dw (dimensiones + hechos) con UPSERT: re-ejecutar no duplica."""
        ti = context["ti"]
        with Auditoria(DAG_ID, context["run_id"], "cargar_dw", "dw.fact_precio_uva", ti.try_number) as aud:
            with transaccion() as conn:
                n = cargas.ejecutar_sql_archivo(conn, f"{config.SQL_DIR}/etl/load_dw_uva.sql")
            aud.resultado(filas_cargadas=n, mensaje="UPSERT en dw.fact_precio_uva y dimensiones")
        return n

    disparar = TriggerDagRunOperator(
        task_id="disparar_indicadores",
        trigger_dag_id="dag_indicadores",
        trigger_run_id="indicadores_desde_ckan__{{ run_id }}",
        conf={"origen": DAG_ID},
        reset_dag_run=True,
        wait_for_completion=False,
        trigger_rule="all_done",  # se dispara aunque la fuente falle: los KPIs usan lo último cargado
    )

    validacion = validar_api()
    recursos = descubrir_recursos()
    extraccion = extraer_raw.expand(recurso=recursos)
    staging = transformar_a_staging()
    dw = cargar_dw()

    validacion >> recursos
    extraccion >> staging >> dw >> disparar


dag_ckan_uva()
