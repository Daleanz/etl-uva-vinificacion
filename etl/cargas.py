"""Cargas a PostgreSQL (raw, staging y dw). Todas idempotentes."""
from __future__ import annotations

import json
import re
from pathlib import Path

import numpy as np
import pandas as pd
from psycopg2.extensions import AsIs, register_adapter
from psycopg2.extras import Json, execute_values

register_adapter(np.int64, lambda v: AsIs(int(v)))
register_adapter(np.float64, lambda v: AsIs(repr(float(v))))
register_adapter(np.bool_, lambda v: AsIs("TRUE" if v else "FALSE"))

COLS_STG_UVA = [
    "row_hash", "fecha", "anio", "mes", "semana_iso", "region_codigo", "region_nombre", "region_orden",
    "comuna", "poder_comprador", "variedad", "unidad", "precio_min", "precio_max", "precio_prom",
    "precio_ref", "rango_precio", "es_atipico", "atributos", "resource_id",
]


def _filas(df: pd.DataFrame, cols):
    sub = df[cols].astype(object)
    sub = sub.where(df[cols].notna(), None)
    return [tuple(r) for r in sub.itertuples(index=False, name=None)]


# ------------------------------------------------------------------ uva (Odepa)
def cargar_raw_uva(conn, run_id, recurso, registros) -> int:
    """Reemplaza el snapshot raw del recurso (particion por resource_id): re-ejecutar no duplica."""
    with conn.cursor() as cur:
        cur.execute("DELETE FROM raw.uva_odepa WHERE resource_id = %s", (recurso["id"],))
        if registros:
            execute_values(
                cur,
                "INSERT INTO raw.uva_odepa (resource_id, resource_name, run_id, registro) VALUES %s",
                [(recurso["id"], recurso.get("name"), run_id, Json(r)) for r in registros],
                page_size=1000,
            )
    return len(registros)


def leer_raw_uva(conn, run_id) -> pd.DataFrame:
    with conn.cursor() as cur:
        cur.execute("SELECT resource_id, registro FROM raw.uva_odepa WHERE run_id = %s", (run_id,))
        filas = cur.fetchall()
    return pd.DataFrame([{**reg, "_resource_id": rid} for rid, reg in filas])


def upsert_staging_uva(conn, df: pd.DataFrame) -> int:
    if df.empty:
        return 0
    sets = ", ".join(f"{c} = EXCLUDED.{c}" for c in COLS_STG_UVA if c != "row_hash")
    sql = (f"INSERT INTO staging.uva_precios ({', '.join(COLS_STG_UVA)}) VALUES %s "
           f"ON CONFLICT (row_hash) DO UPDATE SET {sets}, cargado_en = now()")
    plantilla = "(" + ",".join("%s::jsonb" if c == "atributos" else "%s" for c in COLS_STG_UVA) + ")"
    with conn.cursor() as cur:
        execute_values(cur, sql, _filas(df, COLS_STG_UVA), template=plantilla, page_size=1000)
    return len(df)


def reemplazar_staging_uva(conn, resource_ids, df: pd.DataFrame) -> int:
    """Reemplazo por particion: borra en staging los recursos reprocesados e inserta el snapshot nuevo.
    Asi una correccion de Odepa (precio u observacion editados) no deja filas obsoletas ni duplicadas."""
    with conn.cursor() as cur:
        cur.execute("DELETE FROM staging.uva_precios WHERE resource_id = ANY(%s)", (list(resource_ids),))
    return upsert_staging_uva(conn, df)


def guardar_rechazos(conn, fuente, run_id, df: pd.DataFrame) -> int:
    with conn.cursor() as cur:
        cur.execute("DELETE FROM staging.rechazos WHERE fuente = %s AND run_id = %s", (fuente, run_id))
        if len(df):
            execute_values(
                cur,
                "INSERT INTO staging.rechazos (fuente, run_id, motivo, registro) VALUES %s",
                [(fuente, run_id, r.motivo, Json(json.loads(r.registro))) for r in df.itertuples()],
                page_size=500,
            )
    return len(df)


# ------------------------------------------------------------------ feriados
def cargar_raw_feriados(conn, run_id, anio, url, payload) -> int:
    with conn.cursor() as cur:
        cur.execute("DELETE FROM raw.feriados_api WHERE anio = %s", (anio,))
        cur.execute(
            "INSERT INTO raw.feriados_api (anio, url, run_id, payload) VALUES (%s, %s, %s, %s)",
            (anio, url, run_id, Json(payload)),
        )
    return len(payload) if isinstance(payload, list) else 1


def leer_raw_feriados(conn, run_id):
    with conn.cursor() as cur:
        cur.execute("SELECT anio, payload FROM raw.feriados_api WHERE run_id = %s ORDER BY anio", (run_id,))
        return cur.fetchall()


def reemplazar_staging_feriados(conn, anios, df: pd.DataFrame) -> int:
    """Reemplazo por particion de anio: borra los anios recargados e inserta los nuevos."""
    with conn.cursor() as cur:
        cur.execute("DELETE FROM staging.feriados WHERE anio = ANY(%s)", (list(anios),))
        if len(df):
            execute_values(
                cur,
                "INSERT INTO staging.feriados (fecha, anio, nombre, tipo, irrenunciable) VALUES %s "
                "ON CONFLICT (fecha) DO UPDATE SET nombre = EXCLUDED.nombre, tipo = EXCLUDED.tipo, "
                "irrenunciable = EXCLUDED.irrenunciable, anio = EXCLUDED.anio, cargado_en = now()",
                _filas(df, ["fecha", "anio", "nombre", "tipo", "irrenunciable"]),
            )
    return len(df)


# ------------------------------------------------------------------ SQL
def ejecutar_sql_archivo(conn, ruta, params=None) -> int:
    """Ejecuta un .sql con sentencias separadas por '-- @@'. Devuelve el rowcount de la ultima sentencia."""
    texto = Path(ruta).read_text(encoding="utf-8")
    sentencias = [s.strip() for s in re.split(r"^\s*-- @@\s*$", texto, flags=re.M) if s.strip()]
    ultimo = 0
    with conn.cursor() as cur:
        for s in sentencias:
            if not re.sub(r"--.*", "", s).strip():
                continue
            cur.execute(s, params)
            ultimo = cur.rowcount
    return ultimo
