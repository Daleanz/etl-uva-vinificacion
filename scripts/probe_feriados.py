"""Verifica la API de feriados y muestra como queda normalizada.

Uso:   python scripts/probe_feriados.py                       # usa la URL por defecto
       python scripts/probe_feriados.py "https://date.nager.at/api/v3/PublicHolidays/{anio}/CL"
"""
import os
import sys
from datetime import date

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from etl.feriados import descargar, normalizar_feriados

plantilla = sys.argv[1] if len(sys.argv) > 1 else "https://date.nager.at/api/v3/PublicHolidays/{anio}/CL"
anio = date.today().year
url, payload = descargar(plantilla, anio, max_reintentos=2)
print("URL:", url)
print("Ejemplo crudo:", payload[0] if isinstance(payload, list) else str(payload)[:300])
df, rechazados, duplicados = normalizar_feriados(payload, anio)
print(f"\nFeriados normalizados: {len(df)} | rechazados: {rechazados} | duplicados: {duplicados}")
print(df.head(10).to_string(index=False))
