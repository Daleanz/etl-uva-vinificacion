"""Pruebas offline de la logica de transformacion (no necesitan Airflow ni PostgreSQL).
Ejecutar:  python -m pytest -q   (o)   python tests/test_transform.py
"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import pandas as pd

from etl.feriados import normalizar_feriados
from etl.transform_uva import EsquemaInesperado, recodificar_region, resolver_mapeo, transformar
from etl.utiles import a_fecha, a_numero


def _raw(filas):
    return pd.DataFrame([{**f, "_resource_id": "rid-1", "_id": i} for i, f in enumerate(filas, 1)])


def test_numeros_formato_chileno():
    s = pd.Series(["$1.250,50", "1250,5", "1.250", "350.5", "", None, "abc", "-3"])
    r = a_numero(s).tolist()
    assert r[0] == 1250.5 and r[1] == 1250.5 and r[2] == 1250 and r[3] == 350.5
    assert pd.isna(r[4]) and pd.isna(r[5]) and pd.isna(r[6]) and r[7] == -3


def test_fechas_mixtas():
    f = a_fecha(pd.Series(["2026-01-05", "05/01/2026", "2026-01-05T00:00:00", "basura", None]))
    assert f.iloc[0] == f.iloc[1] == f.iloc[2] == pd.Timestamp("2026-01-05")
    assert pd.isna(f.iloc[3]) and pd.isna(f.iloc[4])


def test_regiones():
    assert recodificar_region("REGION DEL MAULE")[0] == "VII"
    assert recodificar_region("METROPOLITANA DE SANTIAGO")[0] == "RM"
    assert recodificar_region("BIOBIO")[0] == "VIII"
    assert recodificar_region("7")[0] == "VII"
    assert recodificar_region("IV REGION")[0] == "IV"
    assert recodificar_region(None)[0] == "NA"
    assert recodificar_region("ATLANTIDA")[0] == "OTRA"


def test_mapeo_por_patrones_y_override():
    cols = ["Fecha inicio", "Fecha término", "Región", "Poder comprador", "Variedad", "Unidad",
            "Precio mínimo", "Precio máximo", "Precio promedio"]
    m = resolver_mapeo(cols)
    assert m["fecha"] == "Fecha inicio" and m["region"] == "Región"
    assert m["precio_min"] == "Precio mínimo" and m["precio_prom"] == "Precio promedio"
    m2 = resolver_mapeo(cols, {"fecha": "Fecha término"})
    assert m2["fecha"] == "Fecha término"


def test_transformacion_completa():
    filas = [
        {"Fecha inicio": "2026-03-02", "Fecha término": "2026-03-08", "Región": "Maule", "Variedad": "Cabernet Sauvignon",
         "Poder comprador": "Viña X", "Unidad": "$/kg", "Precio mínimo": "300", "Precio máximo": "400", "Precio promedio": "350"},
        # duplicado exacto
        {"Fecha inicio": "2026-03-02", "Fecha término": "2026-03-08", "Región": "Maule", "Variedad": "Cabernet Sauvignon",
         "Poder comprador": "Viña X", "Unidad": "$/kg", "Precio mínimo": "300", "Precio máximo": "400", "Precio promedio": "350"},
        # sin precio promedio: se calcula con min y max; formato chileno
        {"Fecha inicio": "09/03/2026", "Fecha término": "15/03/2026", "Región": "VII Región del Maule", "Variedad": "Cabernet Sauvignon",
         "Poder comprador": "Viña X", "Unidad": "$/kg", "Precio mínimo": "310,5", "Precio máximo": "410", "Precio promedio": None},
        # rechazos
        {"Fecha inicio": "no es fecha", "Región": "Maule", "Variedad": "Syrah", "Precio promedio": "300"},
        {"Fecha inicio": "2026-03-02", "Región": "Maule", "Variedad": "Syrah", "Precio promedio": "0", "Precio mínimo": None, "Precio máximo": None},
        {"Fecha inicio": "2026-03-02", "Región": "Maule", "Variedad": "Syrah", "Precio mínimo": "500", "Precio máximo": "400"},
        {"Fecha inicio": "1999-01-01", "Región": "Maule", "Variedad": "Syrah", "Precio promedio": "300"},
        # region nula y variedad con espacios/tildes
        {"Fecha inicio": "2026-03-16", "Región": None, "Variedad": "  país ", "Precio promedio": "250"},
    ]
    r = transformar(_raw(filas))
    m = r.metricas
    assert m["filas_leidas"] == 8
    assert m["duplicados_eliminados"] == 1
    assert m["filas_rechazadas"] == 4
    assert m["rechazos_por_motivo"] == {"fecha_invalida": 1, "sin_precio": 1, "rango_invertido": 1, "fecha_fuera_de_rango": 1}
    assert m["precios_no_positivos_a_nulo"] == 1
    assert len(r.ok) == 3
    ok = r.ok.set_index("fecha")
    fila2 = r.ok[r.ok["precio_prom"].isna() & (r.ok["region_codigo"] == "VII")].iloc[0]
    assert abs(fila2["precio_ref"] - 360.25) < 1e-9 and abs(fila2["rango_precio"] - 99.5) < 1e-9
    pais = r.ok[r.ok["variedad"] == "PAIS"].iloc[0]
    assert pais["region_codigo"] == "NA" and pais["comuna"] == "SIN INFORMACION" and pais["poder_comprador"] == "SIN INFORMACION"
    assert r.ok["row_hash"].is_unique and r.ok["row_hash"].str.len().eq(32).all()
    assert r.ok["anio"].eq(2026).all()


def test_idempotencia_del_hash():
    filas = [{"Fecha": "2026-03-02", "Región": "Maule", "Variedad": "Syrah", "Precio": "300", "Fecha actualización": "2026-10-01"}]
    h1 = transformar(_raw(filas)).ok["row_hash"].iloc[0]
    filas[0]["Fecha actualización"] = "2026-10-19"   # cambia solo una columna de control
    h2 = transformar(_raw(filas)).ok["row_hash"].iloc[0]
    assert h1 == h2


def test_filtro_por_rango_de_fechas():
    filas = [{"Fecha": "2025-03-02", "Precio": "300"}, {"Fecha": "2026-03-02", "Precio": "310"}]
    r = transformar(_raw(filas), fecha_desde="2026-01-01")
    assert len(r.ok) == 1 and r.metricas["filas_filtradas_por_rango"] == 1 and r.metricas["filas_rechazadas"] == 0


def test_anio_mes_sin_fecha():
    filas = [{"Año": 2026, "Mes": 3, "Precio": "300"}]
    r = transformar(_raw(filas))
    assert str(r.ok["fecha"].iloc[0]) == "2026-03-01"


def test_esquema_inesperado():
    try:
        transformar(_raw([{"x": 1, "y": 2}]))
    except EsquemaInesperado:
        return
    raise AssertionError("debio lanzar EsquemaInesperado")


def test_atipicos():
    filas = [{"Fecha": f"2026-03-{d:02d}", "Variedad": "Syrah", "Precio": "300"} for d in range(1, 11)]
    filas.append({"Fecha": "2026-03-20", "Variedad": "Syrah", "Precio": "5000"})
    r = transformar(_raw(filas))
    assert r.metricas["atipicos_marcados"] == 1
    assert r.ok.loc[r.ok["precio_ref"] == 5000, "es_atipico"].all()


def test_feriados_formatos():
    gob = [{"nombre": "Año Nuevo", "comentarios": "", "fecha": "2026-01-01", "irrenunciable": "1", "tipo": "Civil"},
           {"nombre": "Viernes Santo", "fecha": "2026-04-03", "irrenunciable": "0", "tipo": "Religioso"},
           {"nombre": "Fuera de anio", "fecha": "2025-12-25", "tipo": "Civil"}]
    df, rech, dup = normalizar_feriados(gob, 2026)
    assert len(df) == 2 and rech == 1 and bool(df.iloc[0]["irrenunciable"]) is True
    nager = [{"date": "2026-01-01", "localName": "Año Nuevo", "name": "New Year's Day", "types": ["Public"]},
             {"date": "2026-01-01", "localName": "Duplicado", "name": "dup", "types": ["Public"]}]
    df2, rech2, dup2 = normalizar_feriados(nager, 2026)
    assert len(df2) == 1 and dup2 == 1 and df2.iloc[0]["nombre"] == "Año Nuevo" and df2.iloc[0]["tipo"] == "Public"
    boostr = {"status": "success", "data": [{"date": "2026-05-01", "title": "Día del Trabajo", "type": "Civil", "inalienable": True}]}
    df3, _, _ = normalizar_feriados(boostr, 2026)
    assert len(df3) == 1 and bool(df3.iloc[0]["irrenunciable"]) is True


if __name__ == "__main__":
    fallos = 0
    for nombre, fn in list(globals().items()):
        if nombre.startswith("test_") and callable(fn):
            try:
                fn()
                print("OK  ", nombre)
            except Exception as e:  # noqa
                fallos += 1
                print("FAIL", nombre, "->", repr(e))
    sys.exit(1 if fallos else 0)


def test_esquema_real_odepa():
    """Columnas y ejemplos reales devueltos por probe_ckan.py (datos.gob.cl, Odepa)."""
    base = {"Anio": "2026", "Mes": "4", "Fecha precio vigente": "2026-04-07", "ID region": "5", "Region": "Región de Valparaíso",
            "Comuna": "Casablanca", "Poder comprador": "Viña Veramonte", "Sucursal": "Ruta 68, kilómetro 66",
            "Variedad": "Chardonnay (b)", "Precio": "370", "Grado brix": "20", "Fecha proximo precio": "2026-04-15",
            "Proximo precio": "370", "Observaciones": None}
    otra = {**base, "Anio": "2023", "Mes": "3", "Fecha precio vigente": "2023-03-08", "ID region": "4", "Region": "Región de Coquimbo",
            "Comuna": "Ovalle", "Poder comprador": "Corretaje Torres", "Variedad": "Moscatel de Alejandría", "Precio": "170",
            "Grado brix": "12", "Fecha proximo precio": None, "Proximo precio": None,
            "Observaciones": "pagaderos por kilo y si hay mas grado se pagara a fines de cosecha"}
    r = transformar(_raw([base, otra]))
    assert r.metricas["mapeo_columnas"] == {"fecha": "Fecha precio vigente", "region": "Region", "comuna": "Comuna",
                                            "poder_comprador": "Poder comprador", "variedad": "Variedad", "precio_prom": "Precio"}
    assert len(r.ok) == 2 and r.metricas["filas_rechazadas"] == 0
    assert set(r.ok["region_codigo"]) == {"V", "IV"} and set(r.ok["unidad"]) == {"SIN INFORMACION"}
    assert r.ok["precio_ref"].tolist() == [370.0, 170.0]
    # Cualquier cambio de contenido (observaciones, precio, brix) es OTRO registro: no se pierde informacion
    h1 = r.ok["row_hash"].iloc[0]
    for cambio in ({"Observaciones": "precio más IVA"}, {"Precio": "380"}, {"Grado brix": "22"}):
        assert transformar(_raw([{**base, **cambio}])).ok["row_hash"].iloc[0] != h1
    # una fila identica repetida SI es duplicado
    r2 = transformar(_raw([base, dict(base)]))
    assert len(r2.ok) == 1 and r2.metricas["duplicados_eliminados"] == 1
    # caso real de Odepa: misma fecha/comprador/variedad/brix, distinta oferta -> se conservan las dos
    a = {**base, "Precio": "200", "Observaciones": "Precio fijo"}
    b = {**base, "Precio": "220", "Observaciones": "Precio fijo garantizado"}
    assert len(transformar(_raw([a, b])).ok) == 2


def test_atipicos_se_miden_dentro_de_la_region():
    filas = [{"Fecha precio vigente": f"2026-03-{d:02d}", "Region": "Maule", "Variedad": "Syrah", "Precio": str(300 + d)} for d in range(1, 11)]
    filas += [{"Fecha precio vigente": f"2026-03-{d:02d}", "Region": "Valparaiso", "Variedad": "Syrah", "Precio": str(1000 + d)} for d in range(1, 11)]
    r = transformar(_raw(filas))
    assert r.metricas["atipicos_marcados"] == 0   # Valparaiso es caro, pero no atipico respecto de su propia region


def test_regiones_reales_odepa():
    for texto, cod in [("Región de Valparaíso", "V"), ("Región de Coquimbo", "IV"), ("Región Metropolitana de Santiago", "RM"),
                       ("Región del Libertador General Bernardo O'Higgins", "VI"), ("Región del Maule", "VII"),
                       ("Región de Ñuble", "XVI"), ("Región del Biobío", "VIII")]:
        from etl.utiles import clave_texto
        assert recodificar_region(clave_texto(texto))[0] == cod, texto
