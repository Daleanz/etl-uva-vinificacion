"""
## dag_feriados — ETL de la API de Feriados de Chile

Flujo: validar_api + definir_anios -> extraer_raw (1 tarea por año) -> transformar_a_staging
       -> actualizar_dim_tiempo -> disparar_indicadores

* **Schedule**: mensual (día 1, 05:00 Santiago). Los feriados legales cambian muy rara vez (por ley);
  una corrida mensual basta para captar modificaciones y mantener el año siguiente cargado.
* **Rango de años**: por defecto desde la Variable `feriados_anio_inicio` hasta el año siguiente.
  Recargar otro rango: Trigger DAG w/ config -> `anio_desde`, `anio_hasta` (0 = por defecto).
* **Falla controlada para la demo**: `simular_falla = true`.
* Independiente de `dag_ckan_uva`: si una API cae, la otra sigue cargando.
"""
from __future__ import annotations

from datetime import date, timedelta

import pendulum
from airflow.decorators import dag, task
from airflow.models.param import Param
from airflow.operators.trigger_dagrun import TriggerDagRunOperator

from etl import cargas, config, feriados
from etl.audit import Auditoria
from etl.callbacks import registrar_falla, registrar_reintento
from etl.db import transaccion

DAG_ID = "dag_feriados"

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

PLANTILLA_DEFECTO = "https://date.nager.at/api/v3/PublicHolidays/{anio}/CL"


def _plantilla(params) -> str:
    p = config.variable("feriados_url_template", PLANTILLA_DEFECTO)
    return config.romper_url(p) if params.get("simular_falla") else p


@dag(
    dag_id=DAG_ID,
    description="ETL API de Feriados de Chile -> PostgreSQL (dim_tiempo.es_feriado)",
    start_date=pendulum.datetime(2026, 10, 1, tz="America/Santiago"),
    schedule="0 5 1 * *",
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    params={
        "anio_desde": Param(0, type="integer", description="0 = Variable feriados_anio_inicio"),
        "anio_hasta": Param(0, type="integer", description="0 = año actual + 1"),
        "simular_falla": Param(False, type="boolean", description="Demo: usar una URL incorrecta"),
    },
    tags=["etl", "feriados"],
    doc_md=__doc__,
)
def dag_feriados():
    @task(retries=3, retry_delay=timedelta(seconds=15))
    def validar_api(**context):
        """Validación previa: la API debe responder para el año actual."""
        with Auditoria(DAG_ID, context["run_id"], "validar_api", "(api)", context["ti"].try_number) as aud:
            feriados.descargar(_plantilla(context["params"]), date.today().year,
                               timeout=config.variable_int("http_timeout_seg", 30), max_reintentos=2)
            aud.resultado(mensaje="API OK")
        return "API OK"

    @task
    def definir_anios(**context):
        p = context["params"]
        desde = int(p.get("anio_desde") or config.variable_int("feriados_anio_inicio", 2020))
        hasta = int(p.get("anio_hasta") or date.today().year + 1)
        if desde > hasta:
            raise ValueError(f"anio_desde ({desde}) es mayor que anio_hasta ({hasta})")
        return list(range(desde, hasta + 1))

    @task
    def extraer_raw(anio: int, **context):
        """Extrae los feriados de un año y los guarda tal cual en raw.feriados_api."""
        ti, run_id = context["ti"], context["run_id"]
        with Auditoria(DAG_ID, run_id, f"extraer_raw[{ti.map_index}]", "raw.feriados_api", ti.try_number) as aud:
            url, payload = feriados.descargar(_plantilla(context["params"]), anio,
                                              timeout=config.variable_int("http_timeout_seg", 30))
            with transaccion() as conn:
                n = cargas.cargar_raw_feriados(conn, run_id, anio, url, payload)
            aud.resultado(filas_leidas=n, filas_cargadas=n, mensaje=f"año {anio}")
        return anio

    @task(trigger_rule="none_failed_min_one_success")
    def transformar_a_staging(**context):
        """raw -> staging.feriados (normaliza formatos, valida año, elimina duplicados)."""
        import pandas as pd

        run_id, ti = context["run_id"], context["ti"]
        with Auditoria(DAG_ID, run_id, "transformar_a_staging", "staging.feriados", ti.try_number) as aud:
            with transaccion() as conn:
                filas = cargas.leer_raw_feriados(conn, run_id)
                if not filas:
                    raise ValueError("No hay datos en raw para esta ejecución")
                partes, leidas, rechazados, duplicados = [], 0, 0, 0
                for anio, payload in filas:
                    df, rech, dup = feriados.normalizar_feriados(payload, anio)
                    partes.append(df)
                    leidas += len(df) + rech + dup
                    rechazados += rech
                    duplicados += dup
                df_all = pd.concat(partes, ignore_index=True) if partes else pd.DataFrame()
                n = cargas.reemplazar_staging_feriados(conn, [a for a, _ in filas], df_all)
            pct_nulos = round(float(df_all[["nombre", "tipo"]].isna().mean().mean() * 100), 2) if len(df_all) else 0.0
            aud.resultado(filas_leidas=leidas, filas_cargadas=n, filas_rechazadas=rechazados, pct_nulos=pct_nulos,
                          mensaje=f"años={[a for a, _ in filas]} duplicados_eliminados={duplicados}")
        return n

    @task(trigger_rule="none_failed_min_one_success")
    def actualizar_dim_tiempo(**context):
        """Marca es_feriado / nombre_feriado en dw.dim_tiempo para los años recargados."""
        run_id, ti = context["run_id"], context["ti"]
        with Auditoria(DAG_ID, run_id, "actualizar_dim_tiempo", "dw.dim_tiempo", ti.try_number) as aud:
            with transaccion() as conn:
                with conn.cursor() as cur:
                    cur.execute("SELECT MIN(anio), MAX(anio) FROM raw.feriados_api WHERE run_id = %s", (run_id,))
                    desde, hasta = cur.fetchone()
                n = cargas.ejecutar_sql_archivo(
                    conn, f"{config.SQL_DIR}/etl/load_dim_tiempo_feriados.sql",
                    {"anio_desde": desde, "anio_hasta": hasta},
                )
            aud.resultado(filas_cargadas=n, mensaje=f"feriados marcados entre {desde} y {hasta}")
        return n

    disparar = TriggerDagRunOperator(
        task_id="disparar_indicadores",
        trigger_dag_id="dag_indicadores",
        trigger_run_id="indicadores_desde_feriados__{{ run_id }}",
        conf={"origen": DAG_ID},
        reset_dag_run=True,
        wait_for_completion=False,
        trigger_rule="all_done",
    )

    validacion = validar_api()
    anios = definir_anios()
    extraccion = extraer_raw.expand(anio=anios)
    staging = transformar_a_staging()
    dim = actualizar_dim_tiempo()

    validacion >> anios
    extraccion >> staging >> dim >> disparar


dag_feriados()
