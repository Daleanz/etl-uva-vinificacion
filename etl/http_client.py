"""Cliente HTTP robusto: timeouts, reintentos con espera, manejo de 429 (limite de uso) y errores HTTP."""
from __future__ import annotations

import logging
import time

import requests

log = logging.getLogger(__name__)
HEADERS = {"User-Agent": "etl-uva-ucm/1.0 (trabajo academico)", "Accept": "application/json"}


class ApiError(Exception):
    """Error al consumir una API (no se pudo obtener un JSON valido)."""


def get_json(url, params=None, timeout=30, max_reintentos=3, espera_base=2.0):
    ultimo_error = None
    for intento in range(1, max_reintentos + 1):
        try:
            r = requests.get(url, params=params, headers=HEADERS, timeout=timeout)
            if r.status_code == 429:  # limite de consultas
                try:
                    espera = float(r.headers.get("Retry-After", espera_base * intento))
                except ValueError:
                    espera = espera_base * intento
                espera = min(espera, 60)
                log.warning("HTTP 429 en %s; espero %.0fs (intento %d/%d)", url, espera, intento, max_reintentos)
                ultimo_error = ApiError(f"HTTP 429 (limite de uso) en {url}")
                time.sleep(espera)
                continue
            if r.status_code >= 500:
                log.warning("HTTP %s en %s (intento %d/%d)", r.status_code, url, intento, max_reintentos)
                ultimo_error = ApiError(f"HTTP {r.status_code} en {url}")
                time.sleep(espera_base * intento)
                continue
            if r.status_code >= 400:  # 400/401/403/404: reintentar no sirve
                raise ApiError(f"HTTP {r.status_code} en {url}: {r.text[:200]}")
            try:
                return r.json()
            except ValueError:
                raise ApiError(f"La respuesta de {url} no es JSON valido: {r.text[:200]!r}")
        except (requests.Timeout, requests.ConnectionError) as e:
            log.warning("Error de red en %s: %s (intento %d/%d)", url, e, intento, max_reintentos)
            ultimo_error = ApiError(f"Error de red en {url}: {e}")
            time.sleep(espera_base * intento)
    raise ultimo_error or ApiError(f"No se pudo consultar {url}")
