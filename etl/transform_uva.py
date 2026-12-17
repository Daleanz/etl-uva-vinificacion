"""Transformacion de 'Precios de Uva para Vinificacion' (Odepa / datos.gob.cl).

Funcion pura (solo pandas): recibe los registros crudos y devuelve filas limpias, rechazos y metricas.

Como los CSV anuales de Odepa pueden cambiar de nombres de columna, el mapeo hacia los campos canonicos
se resuelve por patrones (ver CANDIDATAS) y se puede forzar con la Variable de Airflow 'ckan_column_map'
(JSON {campo_canonico: columna_original}). Las columnas no mapeadas se conservan en 'atributos' (JSONB).

Transformaciones aplicadas (para documentar en el informe):
  1. Renombrar campos a un esquema canonico
  2. Conversion de tipos (fechas y numeros en formato chileno)
  3. Normalizacion de textos (sin tildes, mayusculas, espacios)
  4. Tratamiento de nulos ('SIN INFORMACION') y de precios <= 0 (a nulo)
  5. Mapeo y recodificacion de regiones (texto/numero -> codigo, nombre y orden norte-sur)
  6. Eliminacion de duplicados EXACTOS (misma fila completa, incluidos precio y observaciones; row_hash)
  7. Campos calculados: anio, mes, semana_iso, precio_ref, rango_precio
  8. Deteccion de valores atipicos (regla IQR por region, variedad y unidad)
  9. Validaciones de calidad con rechazo y motivo
"""
from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass

import numpy as np
import pandas as pd

from .config import ANIO_MAX, ANIO_MIN
from .utiles import a_fecha, a_numero, clave_texto, es_nulo, snake

SIN_INFO = "SIN INFORMACION"
PRECIOS = ("precio_min", "precio_max", "precio_prom")


class EsquemaInesperado(Exception):
    """El recurso no tiene las columnas minimas esperadas (fecha y al menos un precio)."""


CANDIDATAS = {
    "fecha": [r"^fecha$", r"^fecha_(inicio|ini|desde)", r"^fecha(?!.*(actualiz|carga|modific))", r"^(semana|periodo)"],
    "region": [r"^region", r"region"],
    "comuna": [r"^comuna", r"comuna"],
    "poder_comprador": [r"poder_comprador", r"comprador"],
    "variedad": [r"^variedad", r"^cepa", r"tipo_(de_)?uva", r"variedad", r"cepa", r"^producto"],
    "unidad": [r"^unidad", r"unidad"],
    "precio_min": [r"(precio|valor).*(min|desde)", r"^min"],
    "precio_max": [r"(precio|valor).*(max|hasta)", r"^max"],
    "precio_prom": [r"(precio|valor).*(prom|medio)", r"^(prom|promedio)", r"^precio$", r"^valor$", r"^precio", r"^valor"],
}

# (patron sobre texto sin tildes y en mayusculas, codigo, nombre, orden norte->sur)
REGIONES = [
    (r"COQUIMBO", "IV", "Coquimbo", 1),
    (r"VALPARAISO", "V", "Valparaiso", 2),
    (r"METROPOLITANA|SANTIAGO", "RM", "Metropolitana", 3),
    (r"HIGGINS|LIBERTADOR", "VI", "O'Higgins", 4),
    (r"MAULE", "VII", "Maule", 5),
    (r"NUBLE", "XVI", "Nuble", 6),
    (r"BIO ?BIO", "VIII", "Biobio", 7),
]
CODIGO_A_REGION = {cod: (cod, nombre, orden) for _, cod, nombre, orden in REGIONES}
NUM_A_CODIGO = {"4": "IV", "5": "V", "13": "RM", "6": "VI", "7": "VII", "16": "XVI", "8": "VIII"}


def resolver_mapeo(columnas, override=None) -> dict:
    """Devuelve {campo_canonico: columna_original}. 'override' tiene prioridad."""
    override = override or {}
    originales = [c for c in columnas if not str(c).startswith("_")]
    for canon, col in override.items():
        if col not in originales:
            raise EsquemaInesperado(f"ckan_column_map: la columna '{col}' (para '{canon}') no existe. Columnas: {originales}")
    snake_de = {c: snake(c) for c in originales}
    usadas, mapeo = set(), {}
    for canon, patrones in CANDIDATAS.items():
        if canon in override:
            mapeo[canon] = override[canon]
            usadas.add(override[canon])
            continue
        encontrado = None
        for pat in patrones:
            for c in originales:
                if c not in usadas and re.search(pat, snake_de[c]):
                    encontrado = c
                    break
            if encontrado:
                break
        if encontrado:
            mapeo[canon] = encontrado
            usadas.add(encontrado)
    return mapeo


def recodificar_region(valor):
    """Texto/numero de region -> (codigo, nombre, orden). Nulo -> ('NA', 'SIN INFORMACION', 99)."""
    if not isinstance(valor, str):
        return ("NA", SIN_INFO, 99)
    for patron, cod, nombre, orden in REGIONES:
        if re.search(patron, valor):
            return (cod, nombre, orden)
    if valor in CODIGO_A_REGION:
        return CODIGO_A_REGION[valor]
    num = valor.lstrip("0")
    if re.fullmatch(r"\d{1,2}", valor) and num in NUM_A_CODIGO:
        return CODIGO_A_REGION[NUM_A_CODIGO[num]]
    m = re.search(r"\b(RM|XVI|VIII|VII|VI|IV|V)\b", valor)
    if m:
        return CODIGO_A_REGION[m.group(1)]
    return ("OTRA", valor.title(), 98)


@dataclass
class Resultado:
    ok: pd.DataFrame
    rechazados: pd.DataFrame
    metricas: dict


COLUMNAS_SALIDA = [
    "row_hash", "fecha", "anio", "mes", "semana_iso", "region_codigo", "region_nombre", "region_orden",
    "comuna", "poder_comprador", "variedad", "unidad", "precio_min", "precio_max", "precio_prom",
    "precio_ref", "rango_precio", "es_atipico", "atributos", "resource_id",
]


def _buscar(columnas, patron):
    return next((c for c in columnas if re.fullmatch(patron, snake(c))), None)


def _txt_precio(serie: pd.Series) -> pd.Series:
    """Precio como texto estable para el hash (nulo -> '')."""
    return serie.map(lambda x: "" if pd.isna(x) else repr(float(x))).astype(object)


def _registro_json(d: dict) -> str:
    return json.dumps({k: v for k, v in d.items() if not es_nulo(v)}, sort_keys=True, ensure_ascii=False, default=str)


def transformar(df_raw: pd.DataFrame, mapeo_override=None, fecha_desde=None, fecha_hasta=None) -> Resultado:
    df = df_raw.reset_index(drop=True)
    cols_origen = [c for c in df.columns if not str(c).startswith("_")]
    mapeo = resolver_mapeo(cols_origen, mapeo_override)
    usadas = set(mapeo.values())
    n_leidas = len(df)

    out = pd.DataFrame(index=df.index)
    out["resource_id"] = df["_resource_id"] if "_resource_id" in df.columns else None

    # --- fecha ---------------------------------------------------------------------------
    if "fecha" in mapeo:
        out["fecha"] = a_fecha(df[mapeo["fecha"]])
    else:
        c_anio, c_mes = _buscar(cols_origen, r"(anio|ano|year)"), _buscar(cols_origen, r"mes")
        if not (c_anio and c_mes):
            raise EsquemaInesperado(f"No encontre una columna de fecha (ni anio+mes). Columnas: {cols_origen}")
        usadas |= {c_anio, c_mes}
        out["fecha"] = pd.to_datetime(
            pd.DataFrame({"year": a_numero(df[c_anio]), "month": a_numero(df[c_mes]), "day": 1}), errors="coerce"
        )

    # --- precios -------------------------------------------------------------------------
    presentes = [p for p in PRECIOS if p in mapeo]
    if not presentes:
        raise EsquemaInesperado(f"No encontre columnas de precio. Columnas: {cols_origen}")
    no_positivos = 0
    for p in PRECIOS:
        out[p] = a_numero(df[mapeo[p]]) if p in mapeo else np.nan
        malos = out[p] <= 0
        no_positivos += int(malos.sum())
        out.loc[malos, p] = np.nan

    # --- textos --------------------------------------------------------------------------
    for c in ("region", "comuna", "poder_comprador", "variedad", "unidad"):
        out[c] = df[mapeo[c]].map(clave_texto) if c in mapeo else None

    # --- % de nulos (antes de rellenar con 'SIN INFORMACION') -----------------------------
    cols_eval = ["fecha"] + [c for c in ("region", "comuna", "poder_comprador", "variedad", "unidad") if c in mapeo] + presentes
    nulos_col = {c: round(float(out[c].isna().mean() * 100), 2) for c in cols_eval} if n_leidas else {}
    pct_nulos = round(float(np.mean(list(nulos_col.values()))), 2) if nulos_col else 0.0

    # --- regiones: recodificacion ----------------------------------------------------------
    reg = out["region"].map(recodificar_region)
    out["region_codigo"] = [t[0] for t in reg]
    out["region_nombre"] = [t[1] for t in reg]
    out["region_orden"] = [t[2] for t in reg]

    # --- atributos (columnas no mapeadas) y clave natural ------------------------------------
    otras = [c for c in cols_origen if c not in usadas]
    registros_otras = df[otras].to_dict("records") if otras else [{} for _ in range(n_leidas)]
    out["atributos"] = [_registro_json(d) for d in registros_otras]
    clave = {c for c in otras if not re.search(r"actualiz|carga|modific", snake(c))}
    out["_atrib_clave"] = [_registro_json({k: v for k, v in d.items() if k in clave}) for d in registros_otras]

    # --- validaciones: rechazos con motivo ---------------------------------------------------
    f = out["fecha"]
    filtrada = pd.Series(False, index=df.index)
    if fecha_desde:
        filtrada |= f.notna() & (f < pd.Timestamp(fecha_desde))
    if fecha_hasta:
        filtrada |= f.notna() & (f > pd.Timestamp(fecha_hasta))

    motivo = pd.Series("", index=df.index, dtype=object)

    def marcar(mascara, texto):
        motivo[mascara & (motivo == "") & ~filtrada] = texto

    marcar(f.isna(), "fecha_invalida")
    marcar(f.notna() & ((f.dt.year < ANIO_MIN) | (f.dt.year > ANIO_MAX)), "fecha_fuera_de_rango")
    marcar(out[list(PRECIOS)].isna().all(axis=1), "sin_precio")
    marcar(out["precio_min"].notna() & out["precio_max"].notna() & (out["precio_min"] > out["precio_max"]), "rango_invertido")

    rechazo = motivo != ""
    filas_rech = []
    for i in df.index[rechazo]:
        filas_rech.append({
            "motivo": motivo[i], "resource_id": out.at[i, "resource_id"],
            "registro": _registro_json({c: df.at[i, c] for c in cols_origen}),
        })
    rechazados = pd.DataFrame(filas_rech, columns=["motivo", "resource_id", "registro"])

    v = out.loc[~rechazo & ~filtrada].copy()
    metricas = {
        "filas_leidas": n_leidas,
        "filas_filtradas_por_rango": int(filtrada.sum()),
        "filas_rechazadas": len(rechazados),
        "rechazos_por_motivo": rechazados["motivo"].value_counts().to_dict() if len(rechazados) else {},
        "precios_no_positivos_a_nulo": no_positivos,
        "pct_nulos": pct_nulos,
        "nulos_por_columna": nulos_col,
        "mapeo_columnas": mapeo,
    }
    if v.empty:
        metricas.update(duplicados_eliminados=0, atipicos_marcados=0, filas_validas=0)
        return Resultado(pd.DataFrame(columns=COLUMNAS_SALIDA), rechazados, metricas)

    # --- campos calculados -------------------------------------------------------------------
    v["anio"] = v["fecha"].dt.year.astype(int)
    v["mes"] = v["fecha"].dt.month.astype(int)
    v["semana_iso"] = v["fecha"].dt.isocalendar().week.astype(int)
    for c in ("comuna", "poder_comprador", "variedad", "unidad"):
        v[c] = v[c].fillna(SIN_INFO).astype(object)
    v["precio_ref"] = v["precio_prom"].fillna(v[["precio_min", "precio_max"]].mean(axis=1))
    v["rango_precio"] = v["precio_max"] - v["precio_min"]

    # --- duplicados: SOLO filas identicas en todo (incluye precio y observaciones) -> row_hash -----
    # Odepa publica varias ofertas distintas para el mismo comprador/variedad/fecha (condiciones de pago, etc.):
    # no son duplicados y se conservan todas.
    base = (v["fecha"].dt.strftime("%Y-%m-%d") + "|" + v["region_codigo"] + "|" + v["comuna"] + "|"
            + v["poder_comprador"] + "|" + v["variedad"] + "|" + v["unidad"] + "|" + v["_atrib_clave"] + "|"
            + _txt_precio(v["precio_min"]) + "|" + _txt_precio(v["precio_max"]) + "|" + _txt_precio(v["precio_prom"]))
    v["row_hash"] = base.map(lambda s: hashlib.md5(s.encode("utf-8")).hexdigest())
    antes = len(v)
    v = v.drop_duplicates("row_hash", keep="last")
    metricas["duplicados_eliminados"] = antes - len(v)

    # --- atipicos: regla IQR por (region, variedad, unidad), solo si hay >= 8 observaciones -------
    g = v.groupby(["region_codigo", "variedad", "unidad"])["precio_ref"]
    q1 = g.transform(lambda s: s.quantile(0.25))
    q3 = g.transform(lambda s: s.quantile(0.75))
    n = g.transform("count")
    iqr = q3 - q1
    atipico = (n >= 8) & ((v["precio_ref"] < q1 - 1.5 * iqr) | (v["precio_ref"] > q3 + 1.5 * iqr))
    v["es_atipico"] = atipico.fillna(False).astype(bool)
    metricas["atipicos_marcados"] = int(v["es_atipico"].sum())

    v["fecha"] = v["fecha"].dt.date
    metricas["filas_validas"] = len(v)
    return Resultado(v[COLUMNAS_SALIDA].reset_index(drop=True), rechazados, metricas)
