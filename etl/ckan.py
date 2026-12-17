"""Extraccion desde la API CKAN de datos.gob.cl (paginada con limit/offset)."""
from __future__ import annotations

import logging
import re
import time

from .http_client import ApiError, get_json
from .utiles import snake

log = logging.getLogger(__name__)


def validar_api(base: str, timeout=15, max_reintentos=2) -> None:
    data = get_json(f"{base}/package_search", params={"rows": 1}, timeout=timeout, max_reintentos=max_reintentos)
    if not data.get("success"):
        raise ApiError(f"La API CKAN respondio success=false: {data.get('error')}")


def obtener_paquete(base: str, dataset_id: str | None, consulta: str, **kw) -> dict:
    if dataset_id:
        data = get_json(f"{base}/package_show", params={"id": dataset_id}, **kw)
        if not data.get("success"):
            raise ApiError(f"package_show fallo para '{dataset_id}': {data.get('error')}")
        return data["result"]
    data = get_json(f"{base}/package_search", params={"q": consulta, "rows": 20}, **kw)
    objetivo = snake(consulta)
    candidatos = data.get("result", {}).get("results", [])
    for pkg in candidatos:
        if snake(pkg.get("title", "")) == objetivo:
            return pkg
    for pkg in candidatos:
        if objetivo in snake(pkg.get("title", "")):
            return pkg
    raise ApiError(f"No encontre el dataset '{consulta}'. Define la Variable 'ckan_dataset_id' con el name del dataset.")


def listar_recursos(pkg: dict, anios=None) -> list[dict]:
    recursos = []
    for r in pkg.get("resources", []):
        if r.get("datastore_active") is False:
            log.warning("Recurso %s sin datastore activo: se omite", r.get("name"))
            continue
        m = re.search(r"(20\d{2})", r.get("name") or "")
        anio = int(m.group(1)) if m else None
        if anios and anio not in anios:
            continue
        recursos.append({"id": r["id"], "name": r.get("name"), "anio": anio, "formato": r.get("format")})
    if not recursos:
        raise ApiError("El dataset no tiene recursos utilizables por datastore_search (o el filtro de anios no coincide).")
    return recursos


def extraer_registros(base: str, resource_id: str, page_size=1000, max_paginas=2000, pausa=0.2, **kw):
    """Pagina datastore_search hasta cubrir 'total'. Devuelve (registros, total_api)."""
    registros, offset, total = [], 0, None
    for pagina in range(1, max_paginas + 1):
        data = get_json(f"{base}/datastore_search",
                        params={"resource_id": resource_id, "limit": page_size, "offset": offset}, **kw)
        if not data.get("success"):
            raise ApiError(f"datastore_search fallo para {resource_id}: {data.get('error')}")
        res = data["result"]
        total = res.get("total", total)
        lote = res.get("records", [])
        registros.extend(lote)
        offset += len(lote)
        if not lote or (total is not None and offset >= total):
            break
        time.sleep(pausa)  # respeto al limite de consultas
    if total is not None and len(registros) != total:
        log.warning("Recurso %s: se leyeron %d de %d registros", resource_id, len(registros), total)
    return registros, total
