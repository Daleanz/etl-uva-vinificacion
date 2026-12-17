"""Configura Metabase desde cero vía API REST (usuario admin, conexión bi_reader, 16 tarjetas SQL y 3 vistas DAR).

Idempotente: si la colección, tarjetas o dashboards ya existen, los actualiza sin duplicar.
"""
from __future__ import annotations

import os
import re
import sys
import time
import urllib.parse
from pathlib import Path

import requests

MB_URL = os.environ.get("MB_URL", "http://metabase:3000").rstrip("/")
MB_ADMIN_EMAIL = os.environ.get("MB_ADMIN_EMAIL", "admin@ucm.cl")
MB_ADMIN_PASSWORD = os.environ["MB_ADMIN_PASSWORD"]

PG_HOST = os.environ.get("PG_HOST", "postgres")
PG_PORT = int(os.environ.get("PG_PORT", "5432"))
PG_DB = os.environ.get("PG_DB", "dw")
PG_USER = os.environ.get("PG_USER", "bi_reader")
PG_PASSWORD = os.environ["PG_PASSWORD"]

QUERIES_DIR = Path(os.environ.get("QUERIES_DIR", "/opt/bi/queries"))
COLLECTION_NAME = "Uva Vinificación · DAR"
DB_NAME = "PostgreSQL · DW Uva Vinificación"

TAG_DEFS = {
    "anio": {"id": "tag-anio", "name": "anio", "display-name": "Año", "type": "text"},
    "region": {"id": "tag-region", "name": "region", "display-name": "Región", "type": "text"},
    "variedad": {"id": "tag-variedad", "name": "variedad", "display-name": "Variedad", "type": "text"},
}


def esperar_metabase(timeout_seg: int = 240) -> None:
    inicio = time.time()
    while time.time() - inicio < timeout_seg:
        try:
            r = requests.get(f"{MB_URL}/api/health", timeout=5)
            if r.status_code == 200 and r.json().get("status") == "ok":
                print(">> Metabase saludable en", MB_URL)
                return
        except Exception:
            pass
        time.sleep(3)
    raise TimeoutError(f"Metabase no respondió en {timeout_seg}s ({MB_URL})")


def autenticar() -> requests.Session:
    s = requests.Session()
    props = s.get(f"{MB_URL}/api/session/properties", timeout=15).json()
    setup_token = props.get("setup-token")

    if setup_token:
        print(">> Ejecutando setup inicial de Metabase...")
        resp = s.post(
            f"{MB_URL}/api/setup",
            json={
                "token": setup_token,
                "user": {
                    "first_name": "Admin",
                    "last_name": "BI",
                    "email": MB_ADMIN_EMAIL,
                    "password": MB_ADMIN_PASSWORD,
                },
                "prefs": {
                    "site_name": "BI Uva Vinificación · INF-522",
                    "allow_tracking": False,
                },
                "database": None,
            },
            timeout=30,
        )
        resp.raise_for_status()
        session_id = resp.json()["id"]
    else:
        print(">> Metabase ya inicializado; iniciando sesión...")
        resp = s.post(
            f"{MB_URL}/api/session",
            json={"username": MB_ADMIN_EMAIL, "password": MB_ADMIN_PASSWORD},
            timeout=15,
        )
        resp.raise_for_status()
        session_id = resp.json()["id"]

    s.headers.update({"X-Metabase-Session": session_id})
    return s


def asegurar_base_datos(s: requests.Session) -> int:
    dbs = s.get(f"{MB_URL}/api/database", timeout=15).json()
    lista = dbs.get("data", dbs) if isinstance(dbs, dict) else dbs
    for db in lista:
        if db.get("name") == DB_NAME:
            print(f">> Base de datos existente: {DB_NAME} (id={db['id']})")
            return db["id"]

    payload = {
        "engine": "postgres",
        "name": DB_NAME,
        "details": {
            "host": PG_HOST,
            "port": PG_PORT,
            "dbname": PG_DB,
            "user": PG_USER,
            "password": PG_PASSWORD,
            "ssl": False,
            "tunnel-enabled": False,
        },
        "is_full_sync": True,
        "auto_run_queries": True,
    }
    resp = s.post(f"{MB_URL}/api/database", json=payload, timeout=30)
    resp.raise_for_status()
    db_id = resp.json()["id"]
    s.post(f"{MB_URL}/api/database/{db_id}/sync_schema", timeout=15)
    print(f">> Conexión PostgreSQL creada con rol '{PG_USER}' (id={db_id})")
    return db_id


def asegurar_coleccion(s: requests.Session) -> int:
    cols = s.get(f"{MB_URL}/api/collection", timeout=15).json()
    for c in cols:
        if c.get("name") == COLLECTION_NAME and not c.get("archived"):
            print(f">> Colección existente: {COLLECTION_NAME} (id={c['id']})")
            return c["id"]

    resp = s.post(
        f"{MB_URL}/api/collection",
        json={"name": COLLECTION_NAME, "color": "#509EE3", "description": "Solución BI DAR · Evaluación 3 INF-522"},
        timeout=15,
    )
    resp.raise_for_status()
    col_id = resp.json()["id"]
    print(f">> Colección creada: {COLLECTION_NAME} (id={col_id})")
    return col_id


def extraer_template_tags(sql: str) -> dict:
    tags = {}
    for nombre in re.findall(r"\{\{\s*([a-zA-Z0-9_]+)\s*\}\}", sql):
        if nombre in TAG_DEFS:
            tags[nombre] = TAG_DEFS[nombre]
    return tags


def listar_items_coleccion(s: requests.Session, col_id: int) -> tuple[dict[str, int], dict[str, int]]:
    items = s.get(f"{MB_URL}/api/collection/{col_id}/items", timeout=15).json()
    data = items.get("data", items) if isinstance(items, dict) else items
    cards, dashes = {}, {}
    for it in data:
        if it.get("model") == "card":
            cards[it["name"]] = it["id"]
        elif it.get("model") == "dashboard":
            dashes[it["name"]] = it["id"]
    return cards, dashes


def asegurar_tarjeta(
    s: requests.Session,
    db_id: int,
    col_id: int,
    existing_cards: dict[str, int],
    nombre: str,
    archivo_sql: str,
    display: str,
    vis_settings: dict | None = None,
) -> tuple[int, list[str]]:
    sql = (QUERIES_DIR / archivo_sql).read_text(encoding="utf-8")
    tags = extraer_template_tags(sql)
    payload = {
        "name": nombre,
        "collection_id": col_id,
        "display": display,
        "visualization_settings": vis_settings or {},
        "dataset_query": {
            "type": "native",
            "database": db_id,
            "native": {
                "query": sql,
                "template-tags": tags,
            },
        },
    }
    if nombre in existing_cards:
        cid = existing_cards[nombre]
        resp = s.put(f"{MB_URL}/api/card/{cid}", json=payload, timeout=20)
        resp.raise_for_status()
        return cid, list(tags.keys())

    resp = s.post(f"{MB_URL}/api/card", json=payload, timeout=20)
    resp.raise_for_status()
    cid = resp.json()["id"]
    existing_cards[nombre] = cid
    return cid, list(tags.keys())


def asegurar_dashboard(
    s: requests.Session,
    col_id: int,
    existing_dashes: dict[str, int],
    nombre: str,
    descripcion: str,
) -> int:
    if nombre in existing_dashes:
        did = existing_dashes[nombre]
        s.put(f"{MB_URL}/api/dashboard/{did}", json={"name": nombre, "description": descripcion}, timeout=15).raise_for_status()
        return did

    resp = s.post(
        f"{MB_URL}/api/dashboard",
        json={"name": nombre, "description": descripcion, "collection_id": col_id},
        timeout=15,
    )
    resp.raise_for_status()
    did = resp.json()["id"]
    existing_dashes[nombre] = did
    return did


def tarjeta_texto(idx: int, row: int, col: int, size_x: int, size_y: int, texto: str) -> dict:
    return {
        "id": -idx,
        "card_id": None,
        "row": row,
        "col": col,
        "size_x": size_x,
        "size_y": size_y,
        "parameter_mappings": [],
        "visualization_settings": {
            "virtual_card": {
                "name": None,
                "display": "text",
                "visualization_settings": {},
                "archived": False,
                "dataset_query": {},
            },
            "text": texto,
        },
    }


def mapeos_parametros(card_id: int, tag_names: list[str]) -> list[dict]:
    param_map = {"anio": "param_anio", "region": "param_region", "variedad": "param_variedad"}
    return [
        {
            "parameter_id": param_map[t],
            "card_id": card_id,
            "target": ["variable", ["template-tag", t]],
        }
        for t in tag_names
        if t in param_map
    ]


def actualizar_dashboard(s: requests.Session, dash_id: int, dashcards: list[dict], parameters: list[dict] | None = None) -> None:
    payload: dict = {"dashcards": dashcards}
    if parameters is not None:
        payload["parameters"] = parameters
    resp = s.put(f"{MB_URL}/api/dashboard/{dash_id}", json=payload, timeout=30)
    resp.raise_for_status()


def main() -> None:
    esperar_metabase()
    s = autenticar()
    db_id = asegurar_base_datos(s)
    col_id = asegurar_coleccion(s)
    existing_cards, existing_dashes = listar_items_coleccion(s, col_id)

    # 1. Crear/actualizar las 16 tarjetas SQL
    specs = [
        # Dashboard (6)
        ("Semáforo de KPIs (último año con datos)", "exec_01_semaforo.sql", "table", {}),
        ("KPI 1 · Precio promedio ponderado por año ($/kg)", "exec_02_precio_anual.sql", "line", {
            "graph.dimensions": ["anio"], "graph.metrics": ["precio_promedio"], "graph.show_values": True,
        }),
        ("KPI 3 · Índice de precio regional (año más reciente)", "exec_03_indice_regional.sql", "bar", {
            "graph.dimensions": ["region"], "graph.metrics": ["indice"],
            "graph.show_goal": True, "graph.goal_value": 100, "graph.goal_label": "Promedio nacional = 100",
        }),
        ("KPI 2 · % de variedades en alerta por año", "exec_04_pct_alerta.sql", "bar", {
            "graph.dimensions": ["anio"], "graph.metrics": ["pct_variedades_en_alerta"],
            "graph.show_goal": True, "graph.goal_value": 25, "graph.goal_label": "Meta <= 25 %",
        }),
        ("KPI 5 · Diferencia % del precio en semanas con feriado", "exec_05_efecto_feriado.sql", "bar", {
            "graph.dimensions": ["anio"], "graph.metrics": ["diferencia_pct"],
        }),
        ("KPI 4 · % de variedades volátiles por año", "exec_06_pct_volatil.sql", "bar", {
            "graph.dimensions": ["anio"], "graph.metrics": ["pct_variedades_volatiles"],
            "graph.show_goal": True, "graph.goal_value": 25, "graph.goal_label": "Meta <= 25 %",
        }),
        # Analysis (5)
        ("Evolución mensual del precio promedio", "ana_01_evolucion_mensual.sql", "line", {
            "graph.dimensions": ["periodo"], "graph.metrics": ["precio_promedio"],
        }),
        ("Precio promedio por región (norte a sur)", "ana_02_precio_por_region.sql", "bar", {
            "graph.dimensions": ["region"], "graph.metrics": ["precio_promedio"],
        }),
        ("Top 15 variedades por precio promedio", "ana_03_top_variedades.sql", "row", {
            "graph.dimensions": ["variedad"], "graph.metrics": ["precio_promedio"],
        }),
        ("Semanas con feriado vs sin feriado", "ana_04_feriado_vs_sin_feriado.sql", "bar", {
            "graph.dimensions": ["anio", "tipo_semana"], "graph.metrics": ["precio_promedio"],
        }),
        ("Variedades más volátiles (coef. de variación %)", "ana_05_variedades_volatiles.sql", "row", {
            "graph.dimensions": ["variedad"], "graph.metrics": ["coef_variacion_pct"],
            "graph.show_goal": True, "graph.goal_value": 20, "graph.goal_label": "Meta CV <= 20 %",
        }),
        # Reporting (5)
        ("Filas por capa del pipeline (raw -> staging -> dw -> mart)", "rep_01_filas_por_capa.sql", "table", {}),
        ("Auditoría de cargas del ETL", "rep_02_auditoria_cargas.sql", "table", {}),
        ("Detalle de registros de precio (exportable)", "rep_03_detalle_precios.sql", "table", {}),
        ("Registros atípicos excluidos de los KPIs", "rep_04_atipicos_excluidos.sql", "table", {}),
        ("Fallas y reintentos de Airflow", "rep_05_fallas_airflow.sql", "table", {}),
    ]

    cards: dict[str, tuple[int, list[str]]] = {}
    for nombre, sql_file, display, vis in specs:
        cid, tags = asegurar_tarjeta(s, db_id, col_id, existing_cards, nombre, sql_file, display, vis)
        cards[sql_file] = (cid, tags)
        print(f"   - Tarjeta lista: {sql_file} -> id={cid}")

    # 2. Crear los 3 dashboards DAR
    d_exec = asegurar_dashboard(s, col_id, existing_dashes, "Dashboard 1 · Ejecutivo", "Vista ejecutiva DAR: semáforo de los 5 KPIs y tendencias")
    d_ana = asegurar_dashboard(s, col_id, existing_dashes, "Dashboard 2 · Analysis", "Vista exploratoria DAR: filtros por año, región y variedad")
    d_rep = asegurar_dashboard(s, col_id, existing_dashes, "Dashboard 3 · Reporting", "Vista de detalle y trazabilidad DAR: registros exportables y auditoría ETL")

    nav = (
        "### Precios de uva para vinificación (Odepa + Feriados)\n"
        f"[📊 Dashboard](/dashboard/{d_exec}) · "
        f"[🔍 Analysis](/dashboard/{d_ana}) · "
        f"[📋 Reporting](/dashboard/{d_rep})"
    )

    filtros_dar = [
        {"id": "param_anio", "name": "Año", "slug": "anio", "type": "string/=", "sectionId": "string"},
        {"id": "param_region", "name": "Región", "slug": "region", "type": "string/contains", "sectionId": "string"},
        {"id": "param_variedad", "name": "Variedad", "slug": "variedad", "type": "string/contains", "sectionId": "string"},
    ]

    # 3. Armar layout 24 columnas de "1 · Dashboard ejecutivo" (clic salta a Analysis)
    link_to_ana = {"click_behavior": {"type": "link", "linkType": "dashboard", "targetId": d_ana}}
    exec_layout = [
        tarjeta_texto(1, 0, 0, 24, 3, nav + "\n\n*Haz clic en cualquier gráfico o fila del semáforo para investigar en **Analysis**.*"),
        {"id": -2, "card_id": cards["exec_01_semaforo.sql"][0], "row": 3, "col": 0, "size_x": 24, "size_y": 6, "parameter_mappings": [], "visualization_settings": link_to_ana},
        {"id": -3, "card_id": cards["exec_02_precio_anual.sql"][0], "row": 9, "col": 0, "size_x": 12, "size_y": 6, "parameter_mappings": [], "visualization_settings": link_to_ana},
        {"id": -4, "card_id": cards["exec_03_indice_regional.sql"][0], "row": 9, "col": 12, "size_x": 12, "size_y": 6, "parameter_mappings": [], "visualization_settings": link_to_ana},
        {"id": -5, "card_id": cards["exec_04_pct_alerta.sql"][0], "row": 15, "col": 0, "size_x": 8, "size_y": 6, "parameter_mappings": [], "visualization_settings": link_to_ana},
        {"id": -6, "card_id": cards["exec_06_pct_volatil.sql"][0], "row": 15, "col": 8, "size_x": 8, "size_y": 6, "parameter_mappings": [], "visualization_settings": link_to_ana},
        {"id": -7, "card_id": cards["exec_05_efecto_feriado.sql"][0], "row": 15, "col": 16, "size_x": 8, "size_y": 6, "parameter_mappings": [], "visualization_settings": link_to_ana},
    ]
    actualizar_dashboard(s, d_exec, exec_layout, [])

    # 4. Armar layout de "2 · Analysis" (filtros consistentes + clic hacia Reporting)
    link_to_rep = {"click_behavior": {"type": "link", "linkType": "dashboard", "targetId": d_rep}}
    ana_layout = [
        tarjeta_texto(1, 0, 0, 24, 3, nav + "\n\n*Usa los filtros superiores (Año, Región, Variedad). Los KPIs excluyen atípicos.*"),
        {"id": -2, "card_id": cards["ana_01_evolucion_mensual.sql"][0], "row": 3, "col": 0, "size_x": 24, "size_y": 6,
         "parameter_mappings": mapeos_parametros(*cards["ana_01_evolucion_mensual.sql"]), "visualization_settings": link_to_rep},
        {"id": -3, "card_id": cards["ana_02_precio_por_region.sql"][0], "row": 9, "col": 0, "size_x": 12, "size_y": 6,
         "parameter_mappings": mapeos_parametros(*cards["ana_02_precio_por_region.sql"]), "visualization_settings": link_to_rep},
        {"id": -4, "card_id": cards["ana_04_feriado_vs_sin_feriado.sql"][0], "row": 9, "col": 12, "size_x": 12, "size_y": 6,
         "parameter_mappings": mapeos_parametros(*cards["ana_04_feriado_vs_sin_feriado.sql"]), "visualization_settings": link_to_rep},
        {"id": -5, "card_id": cards["ana_03_top_variedades.sql"][0], "row": 15, "col": 0, "size_x": 12, "size_y": 7,
         "parameter_mappings": mapeos_parametros(*cards["ana_03_top_variedades.sql"]), "visualization_settings": link_to_rep},
        {"id": -6, "card_id": cards["ana_05_variedades_volatiles.sql"][0], "row": 15, "col": 12, "size_x": 12, "size_y": 7,
         "parameter_mappings": mapeos_parametros(*cards["ana_05_variedades_volatiles.sql"]), "visualization_settings": link_to_rep},
    ]
    actualizar_dashboard(s, d_ana, ana_layout, filtros_dar)

    # 5. Armar layout de "3 · Reporting"
    rep_layout = [
        tarjeta_texto(1, 0, 0, 24, 3, nav + "\n\n*Para exportar a CSV, XLSX o JSON: usa el ícono de descarga en la esquina superior derecha de cada tabla.*"),
        {"id": -2, "card_id": cards["rep_01_filas_por_capa.sql"][0], "row": 3, "col": 0, "size_x": 10, "size_y": 7,
         "parameter_mappings": [], "visualization_settings": {}},
        {"id": -3, "card_id": cards["rep_02_auditoria_cargas.sql"][0], "row": 3, "col": 10, "size_x": 14, "size_y": 7,
         "parameter_mappings": [], "visualization_settings": {}},
        {"id": -4, "card_id": cards["rep_03_detalle_precios.sql"][0], "row": 10, "col": 0, "size_x": 24, "size_y": 8,
         "parameter_mappings": mapeos_parametros(*cards["rep_03_detalle_precios.sql"]), "visualization_settings": {}},
        {"id": -5, "card_id": cards["rep_04_atipicos_excluidos.sql"][0], "row": 18, "col": 0, "size_x": 12, "size_y": 7,
         "parameter_mappings": mapeos_parametros(*cards["rep_04_atipicos_excluidos.sql"]), "visualization_settings": {}},
        {"id": -6, "card_id": cards["rep_05_fallas_airflow.sql"][0], "row": 18, "col": 12, "size_x": 12, "size_y": 7,
         "parameter_mappings": [], "visualization_settings": {}},
    ]
    actualizar_dashboard(s, d_rep, rep_layout, filtros_dar)

    print(f"Listo. Abre Metabase en http://localhost:3000 (Colección '{COLLECTION_NAME}', dashboards {d_exec}/{d_ana}/{d_rep})")


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(f"ERROR en setup_metabase.py: {exc}", file=sys.stderr)
        sys.exit(1)
