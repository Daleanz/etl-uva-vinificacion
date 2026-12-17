"""API de Feriados de Chile: URL, extraccion y normalizacion (acepta distintos formatos de respuesta)."""
from __future__ import annotations

import pandas as pd

from .http_client import ApiError, get_json
from .utiles import a_fecha

COLUMNAS = ["fecha", "anio", "nombre", "tipo", "irrenunciable"]


def url_anio(plantilla: str, anio: int) -> str:
    return plantilla.format(anio=anio)


def descargar(plantilla: str, anio: int, timeout=30, max_reintentos=3):
    url = url_anio(plantilla, anio)
    payload = get_json(url, timeout=timeout, max_reintentos=max_reintentos)
    if not _items(payload):
        raise ApiError(f"La API de feriados no devolvio registros para {anio} ({url})")
    return url, payload


def _items(payload):
    if isinstance(payload, list):
        return payload
    if isinstance(payload, dict):
        for k in ("data", "holidays", "feriados", "result"):
            if isinstance(payload.get(k), list):
                return payload[k]
    return []


def _primero(d: dict, claves):
    for k in claves:
        if d.get(k) not in (None, ""):
            return d[k]
    return None


def _a_bool(v) -> bool:
    return str(v).strip().lower() in ("1", "true", "si", "sí", "yes", "y")


def normalizar_feriados(payload, anio: int):
    """Devuelve (DataFrame limpio, n_rechazados, n_duplicados).

    Soporta, entre otros, [{fecha, nombre, tipo, irrenunciable}] (apis.digital.gob.cl)
    y [{date, localName, types}] (Nager.Date)."""
    filas = []
    for it in _items(payload):
        if not isinstance(it, dict):
            continue
        tipo = _primero(it, ("tipo", "type", "types"))
        if isinstance(tipo, (list, tuple)):
            tipo = ",".join(map(str, tipo))
        filas.append({
            "fecha": _primero(it, ("fecha", "date")),
            "nombre": _primero(it, ("nombre", "title", "localName", "name")),
            "tipo": tipo,
            "irrenunciable": _a_bool(_primero(it, ("irrenunciable", "inalienable")) or False),
        })
    df = pd.DataFrame(filas, columns=["fecha", "nombre", "tipo", "irrenunciable"])
    total = len(df)
    if total == 0:
        return pd.DataFrame(columns=COLUMNAS), 0, 0
    df["fecha"] = a_fecha(df["fecha"])
    df["nombre"] = df["nombre"].astype("string").str.strip()
    valido = df["fecha"].notna() & (df["fecha"].dt.year == anio)
    rechazados = int((~valido).sum())
    df = df[valido].copy()
    antes = len(df)
    df = df.drop_duplicates("fecha", keep="first")
    duplicados = antes - len(df)
    df["anio"] = anio
    df["fecha"] = df["fecha"].dt.date
    df["nombre"] = df["nombre"].astype(object)
    return df[COLUMNAS].reset_index(drop=True), rechazados, duplicados
