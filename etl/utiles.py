"""Funciones puras de limpieza (sin dependencias de Airflow): textos, numeros y fechas."""
from __future__ import annotations

import re
import unicodedata

import pandas as pd

NULOS_TEXTO = {"", "NA", "N/A", "NAN", "NULL", "NONE", "-", "--", "S/I", "S/D", "SD", "SIN INFORMACION"}


def sin_tildes(texto) -> str:
    return "".join(c for c in unicodedata.normalize("NFKD", str(texto)) if not unicodedata.combining(c))


def snake(nombre) -> str:
    """'Precio Mínimo ($/kg)' -> 'precio_minimo_kg'."""
    s = sin_tildes(nombre).lower().strip()
    return re.sub(r"[^a-z0-9]+", "_", s).strip("_")


def es_nulo(valor) -> bool:
    if valor is None or valor is pd.NA or valor is pd.NaT:
        return True
    return isinstance(valor, float) and valor != valor


def clave_texto(valor):
    """Normaliza texto: sin tildes, MAYUSCULAS, espacios colapsados. Vacios/'N/A' -> None."""
    if es_nulo(valor):
        return None
    s = re.sub(r"\s+", " ", sin_tildes(valor)).strip().upper()
    return None if s in NULOS_TEXTO else s


def a_numero(serie: pd.Series) -> pd.Series:
    """Convierte a numero soportando formato chileno: '$1.250,50', '1250,5', '1.250', '350.5'."""
    if pd.api.types.is_numeric_dtype(serie):
        return serie.astype(float)
    s = serie.astype("string").str.strip()
    s = s.str.replace(r"[^\d,.\-]", "", regex=True)
    ambos = s.str.contains(",", regex=False, na=False) & s.str.contains(".", regex=False, na=False)
    s = s.where(~ambos, s.str.replace(".", "", regex=False).str.replace(",", ".", regex=False))
    solo_coma = s.str.contains(",", regex=False, na=False)
    s = s.where(~solo_coma, s.str.replace(",", ".", regex=False))
    miles = s.str.match(r"^-?\d{1,3}(\.\d{3})+$", na=False)
    s = s.where(~miles, s.str.replace(".", "", regex=False))
    return pd.to_numeric(s, errors="coerce").astype(float)


def a_fecha(serie: pd.Series) -> pd.Series:
    """Convierte a datetime: acepta ISO (2026-01-05, 2026-01-05T00:00:00) y dd/mm/aaaa."""
    if pd.api.types.is_datetime64_any_dtype(serie):
        return serie
    s = serie.astype("string").str.strip().str.slice(0, 10)
    es_iso = s.str.match(r"^\d{4}-\d{2}-\d{2}$", na=False)
    iso = pd.to_datetime(s.where(es_iso), format="%Y-%m-%d", errors="coerce")
    otro = pd.to_datetime(s.where(~es_iso), dayfirst=True, errors="coerce", format="mixed")
    return iso.fillna(otro)
