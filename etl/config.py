"""Configuracion central. Los valores cambiables viven en Variables de Airflow (no en el codigo)."""
from __future__ import annotations

import json
import os
import re

CONN_ID_DW = "dw_postgres"                       # Connection de Airflow hacia PostgreSQL
SQL_DIR = os.environ.get("SQL_DIR", "/opt/airflow/sql")
ANIO_MIN, ANIO_MAX = 2015, 2035                  # rango cubierto por dw.dim_tiempo


def variable(nombre: str, default=None):
    """Lee una Variable de Airflow. Fuera de Airflow (pruebas, scripts) usa variables de entorno."""
    try:
        from airflow.models import Variable

        return Variable.get(nombre, default_var=default)
    except Exception:
        return os.environ.get(nombre.upper(), default)


def variable_int(nombre: str, default: int) -> int:
    try:
        return int(variable(nombre, default))
    except (TypeError, ValueError):
        return default


def variable_json(nombre: str, default=None):
    bruto = variable(nombre, None)
    if not bruto:
        return default if default is not None else {}
    try:
        return json.loads(bruto)
    except json.JSONDecodeError:
        raise ValueError(f"La Variable '{nombre}' no contiene un JSON valido: {bruto!r}")


def romper_url(url: str) -> str:
    """Para la demostracion de falla controlada: cambia el host por uno inexistente (.invalid)."""
    return re.sub(r"^(https?://)[^/]+", r"\1api-url-incorrecta.invalid", url, count=1)
