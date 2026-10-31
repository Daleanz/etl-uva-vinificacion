"""Verifica el dataset de Odepa en datos.gob.cl ANTES de levantar Airflow.

Uso:   pip install requests pandas
       python scripts/probe_ckan.py                      # busca el dataset y prueba todos sus recursos
       python scripts/probe_ckan.py --repeticiones 5     # ademas mide estabilidad (5 llamadas)
Pega la salida completa en el chat / guardala como evidencia para el informe (seccion de fuentes).
"""
import argparse
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import requests

from etl.transform_uva import resolver_mapeo

BASE = "https://datos.gob.cl/api/3/action"
CONSULTA = "Precios de Uva para Vinificación"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--consulta", default=CONSULTA)
    ap.add_argument("--repeticiones", type=int, default=0)
    a = ap.parse_args()

    r = requests.get(f"{BASE}/package_search", params={"q": a.consulta, "rows": 20}, timeout=20)
    r.raise_for_status()
    resultados = r.json()["result"]["results"]
    ds = next((d for d in resultados if "uva" in d["title"].lower() and "vinific" in d["title"].lower()), None)
    if not ds:
        print("No encontre el dataset. Resultados:", [d["title"] for d in resultados])
        sys.exit(1)
    print(f"DATASET: {ds['title']}\n  name (para la Variable ckan_dataset_id) = {ds['name']}")
    print(f"  licencia = {ds.get('license_title')} | modificado = {ds.get('metadata_modified')}")

    campos_por_recurso = {}
    for rec in ds["resources"]:
        print(f"\nRECURSO: {rec.get('name')}\n  id={rec['id']} | formato={rec.get('format')} | datastore_active={rec.get('datastore_active')}")
        try:
            q = requests.get(f"{BASE}/datastore_search", params={"resource_id": rec["id"], "limit": 2}, timeout=20).json()
            if q.get("success"):
                campos = [f["id"] for f in q["result"]["fields"]]
                campos_por_recurso[rec.get("name")] = campos
                print("  total filas:", q["result"]["total"])
                print("  campos:", campos)
                if q["result"]["records"]:
                    print("  ejemplo:", q["result"]["records"][0])
                print("  mapeo sugerido:", resolver_mapeo(campos))
            else:
                print("  datastore_search fallo:", q.get("error"))
        except Exception as e:
            print("  ERROR:", e)

    distintos = {tuple(sorted(c)) for c in campos_por_recurso.values()}
    print("\n>> ¿Mismos campos en todos los años?:", "SI" if len(distintos) <= 1 else "NO (hay que revisar el mapeo por año)")

    if a.repeticiones and ds["resources"]:
        rid = ds["resources"][0]["id"]
        print(f"\nPrueba de estabilidad ({a.repeticiones} llamadas) sobre {rid}")
        for i in range(a.repeticiones):
            t0 = time.time()
            resp = requests.get(f"{BASE}/datastore_search", params={"resource_id": rid, "limit": 5}, timeout=20)
            print(f"  #{i+1} status={resp.status_code} tiempo={time.time()-t0:.2f}s success={resp.json().get('success')}")
            time.sleep(2)


if __name__ == "__main__":
    main()
