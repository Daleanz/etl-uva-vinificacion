"""Acceso a PostgreSQL mediante la Connection 'dw_postgres' de Airflow."""
from __future__ import annotations

from contextlib import contextmanager

from airflow.providers.postgres.hooks.postgres import PostgresHook

from .config import CONN_ID_DW


def get_conn(autocommit: bool = False):
    conn = PostgresHook(postgres_conn_id=CONN_ID_DW).get_conn()
    conn.autocommit = autocommit
    return conn


@contextmanager
def transaccion():
    """Commit si todo sale bien, rollback si hay error."""
    conn = get_conn()
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()
