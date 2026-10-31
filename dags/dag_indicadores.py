"""
## dag_indicadores — KPIs de gestión (esquema mart)

Se dispara automáticamente al terminar `dag_ckan_uva` y `dag_feriados` (también manual).
Cada KPI es una consulta SQL sobre el modelo dimensional (`sql/kpis/*.sql`) y se recalcula completo
(DELETE + INSERT en una transacción), por lo que es idempotente. `max_active_runs=1` evita que dos
disparos simultáneos se pisen.
"""
from __future__ import annotations

from datetime import timedelta

import pendulum
from airflow.decorators import dag, task
from airflow.exceptions import AirflowFailException
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator

from etl import config
from etl.audit import Auditoria
from etl.callbacks import registrar_falla, registrar_reintento
from etl.db import transaccion

DAG_ID = "dag_indicadores"

KPIS = {
    "kpi_01_precio_variedad_anio": "mart.kpi_01_precio_variedad_anio",
    "kpi_02_variacion_interanual": "mart.kpi_02_variacion_interanual",
    "kpi_03_indice_regional": "mart.kpi_03_indice_regional",
    "kpi_04_dispersion_variedad": "mart.kpi_04_dispersion_variedad",
    "kpi_05_efecto_feriado": "mart.kpi_05_efecto_feriado",
}

DEFAULT_ARGS = {
    "owner": "grupo-etl",
    "retries": 2,
    "retry_delay": timedelta(seconds=20),
    "execution_timeout": timedelta(minutes=10),
    "on_failure_callback": registrar_falla,
    "on_retry_callback": registrar_reintento,
}


@dag(
    dag_id=DAG_ID,
    description="Calcula los KPIs de gestión en SQL sobre dw -> mart",
    start_date=pendulum.datetime(2026, 10, 1, tz="America/Santiago"),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    template_searchpath=[config.SQL_DIR],
    tags=["indicadores", "mart"],
    doc_md=__doc__,
)
def dag_indicadores():
    @task
    def verificar_datos(**context):
        """Comprueba que el modelo tenga datos antes de calcular."""
        with Auditoria(DAG_ID, context["run_id"], "verificar_datos", "dw.fact_precio_uva", context["ti"].try_number) as aud:
            with transaccion() as conn, conn.cursor() as cur:
                cur.execute("SELECT COUNT(*) FROM dw.fact_precio_uva")
                n_hechos = cur.fetchone()[0]
                cur.execute("SELECT COUNT(*) FROM dw.dim_tiempo WHERE es_feriado")
                n_feriados = cur.fetchone()[0]
            if n_hechos == 0:
                raise AirflowFailException("dw.fact_precio_uva está vacía: ejecuta primero dag_ckan_uva")
            aud.resultado(filas_leidas=n_hechos, mensaje=f"hechos={n_hechos}, dias_feriado_cargados={n_feriados}")
        return n_hechos

    kpi_tasks = [
        SQLExecuteQueryOperator(task_id=nombre, conn_id=config.CONN_ID_DW, sql=f"kpis/{nombre}.sql")
        for nombre in KPIS
    ]

    @task
    def auditar_kpis(**context):
        """Registra en etl_audit cuántas filas quedó cada tabla del mart."""
        run_id, ti = context["run_id"], context["ti"]
        for nombre, tabla in KPIS.items():
            with Auditoria(DAG_ID, run_id, f"auditar_{nombre}", tabla, ti.try_number) as aud:
                with transaccion() as conn, conn.cursor() as cur:
                    cur.execute(f"SELECT COUNT(*) FROM {tabla}")
                    n = cur.fetchone()[0]
                aud.resultado(filas_cargadas=n, mensaje="KPI recalculado")

    verificacion = verificar_datos()
    auditoria = auditar_kpis()
    verificacion >> kpi_tasks >> auditoria


dag_indicadores()
