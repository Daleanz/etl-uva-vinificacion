"""Auditoria: registra cada intento de tarea en audit.etl_audit (filas, % nulos, duracion, estado)."""
from __future__ import annotations

import logging
import time

from .db import get_conn

log = logging.getLogger(__name__)


class Auditoria:
    """Uso:
        with Auditoria(dag_id, run_id, tarea, "staging.tabla", intento=1) as aud:
            ...
            aud.resultado(filas_leidas=10, filas_cargadas=9, filas_rechazadas=1, pct_nulos=2.5)
    Escribe con autocommit en una conexion aparte: la fila queda registrada aunque la tarea falle y haga rollback.
    """

    def __init__(self, dag_id, run_id, tarea, tabla_destino, intento=1):
        self.dag_id, self.run_id, self.tarea = dag_id, run_id, tarea
        self.tabla_destino, self.intento = tabla_destino, intento
        self.datos = {}
        self.audit_id = None

    def __enter__(self):
        self.t0 = time.time()
        conn = get_conn(autocommit=True)
        try:
            with conn.cursor() as cur:
                cur.execute(
                    """INSERT INTO audit.etl_audit (dag_id, run_id, tarea, intento, tabla_destino, estado)
                       VALUES (%s, %s, %s, %s, %s, 'EN_CURSO') RETURNING audit_id""",
                    (self.dag_id, self.run_id, self.tarea, self.intento, self.tabla_destino),
                )
                self.audit_id = cur.fetchone()[0]
        finally:
            conn.close()
        return self

    def resultado(self, filas_leidas=None, filas_cargadas=None, filas_rechazadas=None, pct_nulos=None, mensaje=None):
        self.datos.update(
            filas_leidas=filas_leidas, filas_cargadas=filas_cargadas,
            filas_rechazadas=filas_rechazadas, pct_nulos=pct_nulos, mensaje=mensaje,
        )

    def __exit__(self, exc_type, exc, tb):
        estado = "ERROR" if exc_type else "EXITO"
        mensaje = self.datos.get("mensaje")
        if exc_type:
            mensaje = f"{exc_type.__name__}: {exc}"[:2000]
        try:
            conn = get_conn(autocommit=True)
            try:
                with conn.cursor() as cur:
                    cur.execute(
                        """UPDATE audit.etl_audit
                              SET filas_leidas=%s, filas_cargadas=%s, filas_rechazadas=%s, pct_nulos=%s,
                                  duracion_seg=%s, estado=%s, mensaje=%s, fin=now()
                            WHERE audit_id=%s""",
                        (self.datos.get("filas_leidas"), self.datos.get("filas_cargadas"),
                         self.datos.get("filas_rechazadas"), self.datos.get("pct_nulos"),
                         round(time.time() - self.t0, 2), estado, mensaje, self.audit_id),
                    )
            finally:
                conn.close()
        except Exception:  # la auditoria nunca debe ocultar el error real de la tarea
            log.exception("No se pudo cerrar el registro de auditoria %s", self.audit_id)
        return False
