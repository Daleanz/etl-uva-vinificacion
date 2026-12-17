"""Callbacks de Airflow: dejan registro de reintentos y fallas en audit.etl_fallas."""
from __future__ import annotations

import logging

from .db import get_conn

log = logging.getLogger(__name__)


def _registrar(tipo: str, context) -> None:
    try:
        ti = context["task_instance"]
        error = str(context.get("exception") or "")[:2000]
        conn = get_conn(autocommit=True)
        try:
            with conn.cursor() as cur:
                cur.execute(
                    """INSERT INTO audit.etl_fallas (dag_id, run_id, task_id, map_index, intento, tipo, error)
                       VALUES (%s, %s, %s, %s, %s, %s, %s)""",
                    (ti.dag_id, context["run_id"], ti.task_id, getattr(ti, "map_index", -1),
                     max(ti.try_number - 1, 1), tipo, error),
                )
        finally:
            conn.close()
        log.error("[%s] %s.%s (intento %s): %s", tipo, ti.dag_id, ti.task_id, ti.try_number, error)
    except Exception:  # un callback nunca debe provocar otra falla
        log.exception("No se pudo registrar la %s", tipo)


def registrar_falla(context) -> None:
    _registrar("FALLA", context)


def registrar_reintento(context) -> None:
    _registrar("REINTENTO", context)
