"""Interfaz conversacional externa (solo lectura) conectada al Data Warehouse PostgreSQL.

Cumple el criterio opcional de Agente Conversacional (Evaluacion 3 · INF-522)
utilizando OpenRouter (enrutador gratuito `openrouter/free`) y el usuario
`bi_reader` de solo lectura sobre los esquemas `dw`, `mart` y `audit`.
"""

from __future__ import annotations

import datetime
import decimal
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
import re
from typing import Any

import psycopg2
import requests


PG_HOST = os.environ.get("PG_HOST", "postgres")
PG_PORT = int(os.environ.get("PG_PORT", "5432"))
PG_DB = os.environ.get("PG_DB", "dw")
PG_USER = os.environ.get("PG_USER", "bi_reader")
PG_PASSWORD = os.environ.get("PG_PASSWORD", "")

OPENROUTER_API_KEY = os.environ.get("OPENROUTER_API_KEY", "").strip()
OPENROUTER_MODEL = os.environ.get("OPENROUTER_MODEL", "openrouter/free").strip() or "openrouter/free"
OPENROUTER_URL = "https://openrouter.ai/api/v1/chat/completions"
CHAT_PORT = int(os.environ.get("CHAT_PORT", "8501"))
MAX_ROWS = 50


SCHEMA_CONTEXT = """
Base de datos PostgreSQL "dw" (Precios de Uva para Vinificacion en Chile · Odepa + Feriados):

1. Esquema dw (Modelo Estrella):
   - dw.dim_tiempo(fecha_key INT, fecha DATE, anio INT, anio_iso INT, trimestre INT, mes INT, nombre_mes TEXT, semana_iso INT, dia_semana INT, nombre_dia TEXT, es_fin_de_semana BOOLEAN, es_feriado BOOLEAN, nombre_feriado TEXT)
   - dw.dim_region(region_key INT, region_codigo TEXT, region_nombre TEXT, orden_norte_sur INT)
   - dw.dim_variedad(variedad_key INT, variedad_nombre TEXT)
   - dw.dim_poder_comprador(poder_comprador_key INT, poder_comprador_nombre TEXT)
   - dw.fact_precio_uva(precio_key BIGINT, fecha_key INT, region_key INT, variedad_key INT, poder_comprador_key INT, comuna TEXT, unidad TEXT, precio_min NUMERIC, precio_max NUMERIC, precio_prom NUMERIC, precio_ref NUMERIC, rango_precio NUMERIC, es_atipico BOOLEAN, cargado_en TIMESTAMPTZ)
     * Nota: Para analisis de precios excluir atipicos con `WHERE NOT es_atipico AND precio_ref IS NOT NULL`. La unidad viene mayoritariamente como 'SIN INFORMACION' (asumida $/kg).

2. Esquema mart (KPIs calculados por dag_indicadores):
   - mart.kpi_01_precio_variedad_anio(anio INT, variedad TEXT, unidad TEXT, n_registros INT, precio_prom NUMERIC, precio_min NUMERIC, precio_max NUMERIC, representativo TEXT)
     * representativo = 'SI' (>=30 obs) o 'NO'. Meta Semaforo KPI 1: >= 80% de observaciones en variedades representativas.
   - mart.kpi_02_variacion_interanual(anio INT, variedad TEXT, unidad TEXT, precio_prom NUMERIC, precio_prom_anio_ant NUMERIC, variacion_pct NUMERIC, estado TEXT)
     * estado IN ('OK', 'ALERTA', 'SIN BASE ANTERIOR'). ALERTA si |variacion_pct| > 15. Meta Semaforo KPI 2: <= 25% de variedades comparables en ALERTA.
   - mart.kpi_03_indice_regional(anio INT, region TEXT, orden_norte_sur INT, unidad TEXT, precio_prom_region NUMERIC, precio_prom_nacional NUMERIC, indice_vs_nacional NUMERIC, estado TEXT)
     * indice_vs_nacional = (precio_prom_region / precio_prom_nacional) * 100. estado = 'DENTRO DE UMBRAL' (90-110) o 'FUERA DE UMBRAL'. Meta Semaforo KPI 3: <= 25% de regiones fuera de umbral.
   - mart.kpi_04_dispersion_variedad(anio INT, variedad TEXT, unidad TEXT, n_registros INT, precio_prom NUMERIC, desv_est NUMERIC, coef_variacion_pct NUMERIC, estado TEXT)
     * estado IN ('ESTABLE', 'VOLATIL', 'MUESTRA INSUFICIENTE'). VOLATIL si coef_variacion_pct > 20. Meta Semaforo KPI 4: <= 25% de variedades comparables en VOLATIL.
   - mart.kpi_05_efecto_feriado(anio_iso INT, unidad TEXT, n_obs_con_feriado INT, precio_prom_con_feriado NUMERIC, n_obs_sin_feriado INT, precio_prom_sin_feriado NUMERIC, diferencia_pct NUMERIC, estado TEXT)
     * estado IN ('SIN EFECTO', 'CON EFECTO', 'SIN DATOS SUFICIENTES'). Requiere >= 10 obs con feriado; SIN EFECTO si |diferencia_pct| <= 5.

3. Esquema raw y audit (solo conteos/monitoreo):
   - raw.raw_ckan_uva, raw.raw_feriados
   - audit.etl_runs(run_id, dag_id, task_id, estado, filas_leidas, filas_insertadas, iniciado_en, terminado_en, mensaje)
""".strip()


SQL_SYSTEM_PROMPT = f"""Eres un analista experto en PostgreSQL para el proyecto "Precios de Uva para Vinificacion (Chile)".
Tu unica tarea en este paso es convertir la pregunta del usuario en UNA consulta SQL de solo lectura (SELECT o WITH) valida para PostgreSQL.

{SCHEMA_CONTEXT}

Reglas estrictas:
1. Devuelve UNICAMENTE la consulta SQL pura, sin bloques markdown (```), sin explicaciones y sin punto y coma al final.
2. Solo usa sentencias SELECT o WITH. Prohibido INSERT, UPDATE, DELETE, DROP, ALTER, TRUNCATE, CREATE, etc.
3. Limita las listas largas con LIMIT 25 (a menos que sea un conteo o resumen agregado).
4. Si preguntan por "el ultimo ano" o "estado actual de los KPIs / semaforo", usa `(SELECT MAX(anio) FROM mart.kpi_01_precio_variedad_anio)` para filtrar el ultimo anio disponible.
5. Si la pregunta es un saludo o no requiere consultar la base de datos (por ejemplo "¿que puedes hacer?"), responde exactamente: NO_SQL: seguido de una respuesta breve en espanol.
"""


ANSWER_SYSTEM_PROMPT = """Eres un asistente ejecutivo de Inteligencia de Negocios (BI) para el proyecto Uva Vinificacion.
Responde en espanol claro, directo y profesional (maximo 5 oraciones o una lista corta), basandote EXCLUSIVAMENTE en los resultados SQL entregados.
Reglas:
- Si la consulta devolvio 0 filas o valores NULL porque las tablas estan vacias, indicalo claramente (por ejemplo: "Las tablas del Data Warehouse/Mart estan vacias en este momento; ejecuta primero los DAGs en Airflow.").
- No inventes cifras ni supongas datos que no aparezcan en los resultados.
- Cuando cites precios, aclara que corresponden a $/kg (unidad registrada como SIN INFORMACION en la fuente Odepa) y excluyen valores atipicos.
"""


FORBIDDEN_SQL_PATTERN = re.compile(
    r"\b(INSERT|UPDATE|DELETE|DROP|ALTER|TRUNCATE|CREATE|GRANT|REVOKE|COPY|EXECUTE|CALL|DO|VACUUM|ANALYZE|LOCK|SET|RESET|PG_SLEEP|PG_READ_FILE|PG_LS_DIR)\b",
    re.IGNORECASE,
)


def strip_sql_fences(raw_text: str) -> str:
    text = raw_text.strip()
    if text.startswith("```"):
        text = re.sub(r"^```[a-zA-Z0-9_-]*\s*", "", text)
        text = re.sub(r"\s*```$", "", text)
    return text.strip().rstrip(";").strip()


def validate_readonly_sql(sql: str) -> str:
    cleaned = strip_sql_fences(sql)
    # Quitar comentarios de linea y bloque antes de validar
    no_comments = re.sub(r"/\*.*?\*/", " ", cleaned, flags=re.DOTALL)
    no_comments = re.sub(r"--[^\n]*", " ", no_comments).strip()
    if not no_comments:
        raise ValueError("La consulta SQL generada esta vacia.")
    if ";" in no_comments:
        raise ValueError("Solo se permite una unica consulta SQL por pregunta.")
    upper_start = no_comments.lstrip("(").upper()
    if not (upper_start.startswith("SELECT") or upper_start.startswith("WITH")):
        raise ValueError("Por seguridad, solo se permiten consultas de lectura (SELECT / WITH).")
    match = FORBIDDEN_SQL_PATTERN.search(no_comments)
    if match:
        raise ValueError(f"Palabra clave no permitida en modo solo lectura: {match.group(1)}")
    return cleaned


def serialize_value(val: Any) -> Any:
    if val is None:
        return None
    if isinstance(val, decimal.Decimal):
        return float(val)
    if isinstance(val, (datetime.datetime, datetime.date)):
        return val.isoformat()
    return val


def get_pg_connection():
    return psycopg2.connect(
        host=PG_HOST,
        port=PG_PORT,
        dbname=PG_DB,
        user=PG_USER,
        password=PG_PASSWORD,
        connect_timeout=5,
    )


def execute_readonly_sql(sql: str) -> tuple[list[str], list[list[Any]], bool]:
    valid_sql = validate_readonly_sql(sql)
    with get_pg_connection() as conn:
        with conn.cursor() as cur:
            cur.execute("SET LOCAL statement_timeout = '5000'")
            cur.execute("SET LOCAL default_transaction_read_only = on")
            cur.execute(valid_sql)
            columns = [desc[0] for desc in (cur.description or [])]
            fetched = cur.fetchmany(MAX_ROWS + 1)
            truncated = len(fetched) > MAX_ROWS
            rows = [[serialize_value(v) for v in row] for row in fetched[:MAX_ROWS]]
            return columns, rows, truncated


def get_dw_status() -> dict[str, Any]:
    try:
        with get_pg_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT
                        (SELECT COUNT(*) FROM dw.fact_precio_uva) AS fact_rows,
                        (SELECT COUNT(*) FROM mart.kpi_01_precio_variedad_anio) AS kpi1_rows,
                        (SELECT MAX(anio) FROM mart.kpi_01_precio_variedad_anio) AS ultimo_anio
                    """
                )
                row = cur.fetchone()
                return {
                    "ok": True,
                    "fact_rows": int(row[0] or 0),
                    "kpi1_rows": int(row[1] or 0),
                    "ultimo_anio": row[2],
                }
    except Exception as exc:
        return {"ok": False, "error": str(exc)}


def call_openrouter(messages: list[dict[str, str]], temperature: float = 0.1) -> str:
    if not OPENROUTER_API_KEY:
        raise RuntimeError(
            "Falta OPENROUTER_API_KEY en el archivo .env. Agregala y reinicia el contenedor bi-chat."
        )
    headers = {
        "Authorization": f"Bearer {OPENROUTER_API_KEY}",
        "Content-Type": "application/json",
        "HTTP-Referer": "http://localhost:8501",
        "X-Title": "Uva Vinificacion DAR Chat",
    }
    payload = {
        "model": OPENROUTER_MODEL,
        "messages": messages,
        "temperature": temperature,
    }
    resp = requests.post(OPENROUTER_URL, headers=headers, json=payload, timeout=45)
    if resp.status_code >= 400:
        try:
            detail = resp.json().get("error", {}).get("message", resp.text)
        except Exception:
            detail = resp.text
        raise RuntimeError(f"OpenRouter ({resp.status_code}): {detail}")
    data = resp.json()
    choices = data.get("choices") or []
    if not choices:
        raise RuntimeError("OpenRouter no devolvio respuesta.")
    content = (choices[0].get("message") or {}).get("content") or ""
    return content.strip()


def answer_question(question: str) -> dict[str, Any]:
    question = question.strip()
    if not question:
        raise ValueError("Escribe una pregunta antes de enviar.")

    raw_sql = call_openrouter(
        [
            {"role": "system", "content": SQL_SYSTEM_PROMPT},
            {"role": "user", "content": question},
        ],
        temperature=0.0,
    )

    if raw_sql.upper().startswith("NO_SQL:"):
        direct_answer = raw_sql.split(":", 1)[1].strip()
        return {
            "answer": direct_answer,
            "sql": None,
            "columns": [],
            "rows": [],
            "truncated": False,
        }

    sql = strip_sql_fences(raw_sql)
    try:
        columns, rows, truncated = execute_readonly_sql(sql)
    except Exception as first_err:
        # Un reintento automatico pasando el error de PostgreSQL al modelo
        repaired_raw = call_openrouter(
            [
                {"role": "system", "content": SQL_SYSTEM_PROMPT},
                {"role": "user", "content": question},
                {"role": "assistant", "content": sql},
                {
                    "role": "user",
                    "content": f"La consulta fallo en PostgreSQL con el error: {first_err}. Corrige y devuelve SOLO el SQL valido.",
                },
            ],
            temperature=0.0,
        )
        sql = strip_sql_fences(repaired_raw)
        columns, rows, truncated = execute_readonly_sql(sql)

    preview_data = {
        "columns": columns,
        "rows": rows[:25],
        "total_rows_returned": len(rows),
        "truncated": truncated,
    }
    try:
        answer = call_openrouter(
            [
                {"role": "system", "content": ANSWER_SYSTEM_PROMPT},
                {
                    "role": "user",
                    "content": (
                        f"Pregunta del usuario: {question}\n\n"
                        f"Consulta SQL ejecutada:\n{sql}\n\n"
                        f"Resultados reales de PostgreSQL (JSON):\n{json.dumps(preview_data, ensure_ascii=False)}"
                    ),
                },
            ],
            temperature=0.2,
        )
    except Exception:
        # Si OpenRouter limita la segunda llamada por cuota, entregamos igual los datos reales
        if not rows:
            answer = "La consulta se ejecuto en PostgreSQL y devolvio 0 filas (las tablas pueden estar vacias si aun no corre el ETL)."
        else:
            answer = f"Consulta ejecutada correctamente en PostgreSQL ({len(rows)} fila(s) encontradas). Revisa la tabla adjunta."

    return {
        "answer": answer,
        "sql": sql,
        "columns": columns,
        "rows": rows,
        "truncated": truncated,
    }


HTML_PAGE = """<!doctype html>
<html lang="es">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>Asistente BI · Uva Vinificacion (DAR)</title>
  <style>
    :root {
      --bg: #f6f4ef;
      --surface: #ffffff;
      --surface-alt: #efece4;
      --ink: #1e1b18;
      --muted: #5f584f;
      --accent: #6b1d2f;
      --accent-hover: #531523;
      --border: #ddd6c8;
      --ok-bg: #e7f3eb;
      --ok-ink: #1f5c35;
      --warn-bg: #fdf1e2;
      --warn-ink: #8a4b08;
    }
    * { box-sizing: border-box; }
    body {
      margin: 0;
      font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
      background: var(--bg);
      color: var(--ink);
      line-height: 1.5;
    }
    .wrap {
      max-width: 920px;
      margin: 0 auto;
      padding: 24px 18px 40px;
    }
    header {
      display: flex;
      flex-wrap: wrap;
      justify-content: space-between;
      align-items: center;
      gap: 12px;
      padding-bottom: 16px;
      border-bottom: 2px solid var(--border);
      margin-bottom: 20px;
    }
    h1 {
      font-size: 1.35rem;
      margin: 0 0 4px;
      letter-spacing: -0.01em;
    }
    .sub {
      margin: 0;
      font-size: 0.88rem;
      color: var(--muted);
    }
    .status {
      font-size: 0.82rem;
      font-weight: 600;
      padding: 6px 12px;
      border-radius: 6px;
      background: var(--surface-alt);
      border: 1px solid var(--border);
    }
    .status.ok { background: var(--ok-bg); color: var(--ok-ink); border-color: #b7dec3; }
    .status.warn { background: var(--warn-bg); color: var(--warn-ink); border-color: #f0cfa4; }
    .prompts {
      display: grid;
      grid-template-columns: repeat(auto-fit, minmax(200px, 1fr));
      gap: 8px;
      margin-bottom: 16px;
    }
    .prompt-btn {
      text-align: left;
      background: var(--surface);
      border: 1px solid var(--border);
      border-radius: 8px;
      padding: 10px 12px;
      font-size: 0.84rem;
      color: var(--ink);
      cursor: pointer;
      transition: border-color 0.15s, background 0.15s;
    }
    .prompt-btn:hover {
      border-color: var(--accent);
      background: #fbf9f6;
    }
    .composer {
      display: flex;
      gap: 10px;
      background: var(--surface);
      padding: 12px;
      border: 1px solid var(--border);
      border-radius: 10px;
      margin-bottom: 20px;
    }
    textarea {
      flex: 1;
      border: 1px solid var(--border);
      border-radius: 6px;
      padding: 10px 12px;
      font-family: inherit;
      font-size: 0.95rem;
      resize: vertical;
      min-height: 48px;
      max-height: 140px;
    }
    textarea:focus {
      outline: 2px solid var(--accent);
      border-color: transparent;
    }
    .send-btn {
      background: var(--accent);
      color: #ffffff;
      border: none;
      border-radius: 6px;
      padding: 0 20px;
      font-weight: 600;
      font-size: 0.92rem;
      cursor: pointer;
      white-space: nowrap;
    }
    .send-btn:hover { background: var(--accent-hover); }
    .send-btn:disabled { opacity: 0.55; cursor: not-allowed; }
    .history {
      display: flex;
      flex-direction: column;
      gap: 16px;
    }
    .card {
      background: var(--surface);
      border: 1px solid var(--border);
      border-radius: 10px;
      padding: 16px;
    }
    .q-label {
      font-size: 0.78rem;
      text-transform: uppercase;
      letter-spacing: 0.04em;
      color: var(--muted);
      font-weight: 700;
      margin-bottom: 4px;
    }
    .q-text {
      font-weight: 600;
      margin-bottom: 12px;
    }
    .a-text {
      white-space: pre-wrap;
      margin-bottom: 12px;
    }
    .err {
      color: #8f1d2c;
      background: #fbecee;
      border: 1px solid #ecc4ca;
      padding: 10px 12px;
      border-radius: 6px;
      font-size: 0.9rem;
    }
    details {
      margin-top: 10px;
      border-top: 1px solid var(--border);
      padding-top: 10px;
    }
    summary {
      cursor: pointer;
      font-size: 0.84rem;
      font-weight: 600;
      color: var(--accent);
    }
    pre {
      background: #1d1c1a;
      color: #f3efe6;
      padding: 12px;
      border-radius: 6px;
      overflow-x: auto;
      font-size: 0.82rem;
      margin: 8px 0 12px;
    }
    .table-wrap {
      overflow-x: auto;
      max-height: 300px;
      border: 1px solid var(--border);
      border-radius: 6px;
    }
    table {
      width: 100%;
      border-collapse: collapse;
      font-size: 0.83rem;
    }
    th, td {
      text-align: left;
      padding: 7px 10px;
      border-bottom: 1px solid var(--border);
      white-space: nowrap;
    }
    th {
      background: var(--surface-alt);
      position: sticky;
      top: 0;
      font-weight: 600;
    }
  </style>
</head>
<body>
  <div class="wrap">
    <header>
      <div>
        <h1>Asistente Conversacional · Uva Vinificación (DAR)</h1>
        <p class="sub">Consultas en lenguaje natural sobre PostgreSQL (<code>dw</code> y <code>mart</code>) · Usuario solo lectura <code>bi_reader</code></p>
      </div>
      <div id="statusBadge" class="status">Verificando base de datos...</div>
    </header>

    <div class="prompts">
      <button class="prompt-btn" data-q="¿Qué KPIs están fuera de meta en el último año según el semáforo?">¿Qué KPIs están fuera de meta en el último año?</button>
      <button class="prompt-btn" data-q="¿Cuál fue la región con el índice más alto y más bajo en el último año (KPI 3)?">¿Región más cara y más barata (KPI 3)?</button>
      <button class="prompt-btn" data-q="¿Qué variedades están en alerta en el KPI 2 de variación interanual en el último año?">¿Variedades en alerta en el KPI 2?</button>
      <button class="prompt-btn" data-q="¿Cuántas filas hay cargadas actualmente en dw.fact_precio_uva y en las tablas mart?">¿Cuántas filas hay en dw y mart ahora?</button>
    </div>

    <form id="chatForm" class="composer">
      <textarea id="questionInput" placeholder="Escribe tu pregunta sobre precios, regiones, variedades, feriados o KPIs..."></textarea>
      <button id="sendBtn" class="send-btn" type="submit">Consultar IA</button>
    </form>

    <div id="history" class="history"></div>
  </div>

  <script>
    const statusBadge = document.getElementById("statusBadge");
    const chatForm = document.getElementById("chatForm");
    const questionInput = document.getElementById("questionInput");
    const sendBtn = document.getElementById("sendBtn");
    const historyEl = document.getElementById("history");

    async function loadStatus() {
      try {
        const res = await fetch("/api/health");
        const data = await res.json();
        if (!data.ok) {
          statusBadge.textContent = "Sin conexion a PostgreSQL";
          statusBadge.className = "status warn";
          return;
        }
        if (data.fact_rows === 0) {
          statusBadge.textContent = "Base conectada · 0 filas (esperando ETL)";
          statusBadge.className = "status warn";
        } else {
          statusBadge.textContent = "Base conectada · " + data.fact_rows.toLocaleString("es-CL") + " hechos (hasta " + (data.ultimo_anio || "-") + ")";
          statusBadge.className = "status ok";
        }
      } catch (err) {
        statusBadge.textContent = "Error al consultar estado";
        statusBadge.className = "status warn";
      }
    }

    function renderCard(question, payload, errorMsg) {
      const card = document.createElement("div");
      card.className = "card";

      const qLabel = document.createElement("div");
      qLabel.className = "q-label";
      qLabel.textContent = "Pregunta";
      card.appendChild(qLabel);

      const qText = document.createElement("div");
      qText.className = "q-text";
      qText.textContent = question;
      card.appendChild(qText);

      if (errorMsg) {
        const errDiv = document.createElement("div");
        errDiv.className = "err";
        errDiv.textContent = errorMsg;
        card.appendChild(errDiv);
      } else {
        const aLabel = document.createElement("div");
        aLabel.className = "q-label";
        aLabel.textContent = "Respuesta";
        card.appendChild(aLabel);

        const aText = document.createElement("div");
        aText.className = "a-text";
        aText.textContent = payload.answer || "";
        card.appendChild(aText);

        if (payload.sql) {
          const details = document.createElement("details");
          details.open = true;
          const summary = document.createElement("summary");
          summary.textContent = "Ver SQL ejecutado (solo lectura) y datos reales (" + payload.rows.length + " filas)";
          details.appendChild(summary);

          const pre = document.createElement("pre");
          pre.textContent = payload.sql;
          details.appendChild(pre);

          if (payload.columns && payload.columns.length > 0) {
            const wrap = document.createElement("div");
            wrap.className = "table-wrap";
            const table = document.createElement("table");
            const thead = document.createElement("thead");
            const trHead = document.createElement("tr");
            for (const col of payload.columns) {
              const th = document.createElement("th");
              th.textContent = col;
              trHead.appendChild(th);
            }
            thead.appendChild(trHead);
            table.appendChild(thead);

            const tbody = document.createElement("tbody");
            for (const row of payload.rows) {
              const tr = document.createElement("tr");
              for (const cell of row) {
                const td = document.createElement("td");
                td.textContent = cell === null || cell === undefined ? "NULL" : String(cell);
                tr.appendChild(td);
              }
              tbody.appendChild(tr);
            }
            table.appendChild(tbody);
            wrap.appendChild(table);
            details.appendChild(wrap);
          }
          card.appendChild(details);
        }
      }

      historyEl.prepend(card);
    }

    async function ask(question) {
      const q = question.trim();
      if (!q) return;
      sendBtn.disabled = true;
      sendBtn.textContent = "Consultando...";
      try {
        const res = await fetch("/api/ask", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ question: q }),
        });
        const data = await res.json();
        if (!res.ok) {
          renderCard(q, null, data.error || "Error al procesar la consulta.");
        } else {
          renderCard(q, data, null);
        }
      } catch (err) {
        renderCard(q, null, "No se pudo contactar al servidor local.");
      } finally {
        sendBtn.disabled = false;
        sendBtn.textContent = "Consultar IA";
        loadStatus();
      }
    }

    chatForm.addEventListener("submit", (e) => {
      e.preventDefault();
      const q = questionInput.value;
      questionInput.value = "";
      ask(q);
    });

    questionInput.addEventListener("keydown", (e) => {
      if (e.key === "Enter" && !e.shiftKey) {
        e.preventDefault();
        chatForm.requestSubmit();
      }
    });

    document.querySelectorAll(".prompt-btn").forEach((btn) => {
      btn.addEventListener("click", () => {
        const q = btn.getAttribute("data-q") || "";
        questionInput.value = q;
        ask(q);
      });
    });

    loadStatus();
  </script>
</body>
</html>
"""


class ChatHandler(BaseHTTPRequestHandler):
    def log_message(self, format: str, *args: Any) -> None:
        return

    def _send_json(self, status: int, payload: dict[str, Any]) -> None:
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self) -> None:
        if self.path == "/" or self.path.startswith("/?"):
            body = HTML_PAGE.encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        if self.path == "/api/health":
            self._send_json(200, get_dw_status())
            return
        self._send_json(404, {"error": "Ruta no encontrada."})

    def do_POST(self) -> None:
        if self.path != "/api/ask":
            self._send_json(404, {"error": "Ruta no encontrada."})
            return
        try:
            length = int(self.headers.get("Content-Length", "0"))
            raw = self.rfile.read(length)
            body = json.loads(raw.decode("utf-8"))
            result = answer_question(str(body.get("question", "")))
            self._send_json(200, result)
        except Exception as exc:
            self._send_json(400, {"error": str(exc)})


def main() -> None:
    server = ThreadingHTTPServer(("0.0.0.0", CHAT_PORT), ChatHandler)
    print(f"BI Chat listo en http://0.0.0.0:{CHAT_PORT} (modelo={OPENROUTER_MODEL})", flush=True)
    server.serve_forever()


if __name__ == "__main__":
    main()
