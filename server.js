import http from 'node:http';
import fs from 'node:fs';
import path from 'node:path';

const PORT = 3000;
const HOST = '0.0.0.0';

function fileExists(relPath) {
  return fs.existsSync(path.join(process.cwd(), relPath));
}

function renderHtml() {
  const e2Checks = [
    { file: 'docker-compose.yml', desc: 'PostgreSQL 16 + Airflow 2.9.3 (LocalExecutor)' },
    { file: 'dags/dag_ckan_uva.py', desc: 'DAG extracción Odepa (datos.gob.cl)' },
    { file: 'dags/dag_feriados.py', desc: 'DAG extracción Feriados Chile (Nager.Date)' },
    { file: 'dags/dag_indicadores.py', desc: 'DAG cálculo de 5 KPIs en mart.*' },
    { file: 'sql/03_dw.sql', desc: 'Modelo dimensional estrella (dw)' },
    { file: 'sql/04_mart.sql', desc: 'Tablas KPI (mart.kpi_01..05)' },
  ];

  const e3Checks = [
    { file: 'docker-compose.override.yml', desc: 'Servicios metabase (3000) y metabase-setup' },
    { file: 'docker/postgres-init/02-bi-init.sh', desc: 'BD metabase + rol bi_reader (SELECT + default privileges)' },
    { file: 'sql/reset_demo.sql', desc: 'Vaciado de capas para demo en vivo (conserva dim_tiempo)' },
    { file: 'bi/setup_metabase.py', desc: 'Creación automática de conexión, 16 tarjetas y 3 vistas DAR' },
    { file: 'bi/queries', desc: 'Carpeta con las 16 consultas SQL (exec_*, ana_*, rep_*)' },
  ];

  const badge = (ok) =>
    ok
      ? '<span class="badge ok">Presente</span>'
      : '<span class="badge missing">Falta en este repo</span>';

  return `<!DOCTYPE html>
<html lang="es">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>Defensa E3 · ETL Uva Vinificación (INF-522)</title>
  <style>
    :root {
      --bg: #f8fafc;
      --card: #ffffff;
      --text: #0f172a;
      --muted: #475569;
      --border: #e2e8f0;
      --primary: #1e3a8a;
      --ok-bg: #dcfce7;
      --ok-fg: #166534;
      --warn-bg: #fee2e2;
      --warn-fg: #991b1b;
    }
    * { box-sizing: border-box; }
    body {
      margin: 0;
      font-family: system-ui, -apple-system, Segoe UI, Roboto, sans-serif;
      background: var(--bg);
      color: var(--text);
      line-height: 1.5;
    }
    header {
      background: var(--primary);
      color: #fff;
      padding: 24px 20px;
    }
    .container {
      max-width: 1040px;
      margin: 0 auto;
      padding: 20px;
    }
    header h1 { margin: 0 0 6px; font-size: 1.5rem; }
    header p { margin: 0; opacity: 0.9; font-size: 0.95rem; }
    .grid {
      display: grid;
      grid-template-columns: repeat(auto-fit, minmax(320px, 1fr));
      gap: 16px;
      margin-bottom: 16px;
    }
    .card {
      background: var(--card);
      border: 1px solid var(--border);
      border-radius: 10px;
      padding: 18px;
      margin-bottom: 16px;
    }
    h2 { margin: 0 0 12px; font-size: 1.1rem; color: var(--primary); }
    ul.checklist { list-style: none; padding: 0; margin: 0; }
    ul.checklist li {
      display: flex;
      justify-content: space-between;
      align-items: center;
      gap: 12px;
      padding: 8px 0;
      border-bottom: 1px solid var(--border);
      font-size: 0.9rem;
    }
    ul.checklist li:last-child { border-bottom: none; }
    .badge {
      padding: 2px 8px;
      border-radius: 6px;
      font-size: 0.78rem;
      font-weight: 600;
      white-space: nowrap;
    }
    .badge.ok { background: var(--ok-bg); color: var(--ok-fg); }
    .badge.missing { background: var(--warn-bg); color: var(--warn-fg); }
    code, pre {
      font-family: ui-monospace, SFMono-Regular, Menlo, monospace;
      font-size: 0.85rem;
    }
    pre {
      background: #0f172a;
      color: #e2e8f0;
      padding: 12px 14px;
      border-radius: 8px;
      overflow-x: auto;
    }
    table { width: 100%; border-collapse: collapse; font-size: 0.88rem; }
    th, td { text-align: left; padding: 8px 10px; border-bottom: 1px solid var(--border); }
    th { background: #f1f5f9; color: var(--primary); }
    .note {
      background: #fef9c3;
      border: 1px solid #fde047;
      border-radius: 8px;
      padding: 12px 14px;
      font-size: 0.9rem;
      margin-bottom: 16px;
    }
  </style>
</head>
<body>
  <header>
    <div class="container">
      <h1>INF-522 · Defensa Evaluación 3: Del ETL a la decisión</h1>
      <p>Panel de diagnóstico del repositorio y guía de ejecución en tu PC (Airflow + PostgreSQL 16 + Metabase DAR)</p>
    </div>
  </header>

  <main class="container">
    <div class="note">
      <strong>Nota importante:</strong> Los archivos Python, SQL y Docker de tu proyecto permanecen intactos.
      Este servidor ligero solo mantiene activo el puerto 3000 de vista previa; la ejecución real del ETL y Metabase se realiza con <strong>Docker Desktop en tu PC</strong>.
    </div>

    <div class="grid">
      <section class="card">
        <h2>Estado Evaluación 2 (ETL Base)</h2>
        <ul class="checklist">
          ${e2Checks.map((c) => `<li><div><code>${c.file}</code><br><small style="color:var(--muted)">${c.desc}</small></div>${badge(fileExists(c.file))}</li>`).join('')}
        </ul>
      </section>

      <section class="card">
        <h2>Estado Evaluación 3 (Metabase + DAR)</h2>
        <ul class="checklist">
          ${e3Checks.map((c) => `<li><div><code>${c.file}</code><br><small style="color:var(--muted)">${c.desc}</small></div>${badge(fileExists(c.file))}</li>`).join('')}
        </ul>
      </section>
    </div>

    <section class="card">
      <h2>Comandos para levantar y demostrar en vivo en tu PC (Jueves)</h2>
      <p style="margin:0 0 8px">1. Crea <code>.env</code> desde <code>.env.example</code> (solo letras y números, sin subirlo al .zip) con claves como <code>POSTGRES_PASSWORD</code>, <code>BI_READER_PASSWORD</code>, <code>MB_ADMIN_EMAIL</code>, <code>MB_ADMIN_PASSWORD</code> y levanta limpio:</p>
      <pre>docker compose down -v
docker compose up -d --build
docker compose logs -f metabase-setup</pre>
      <p style="margin:12px 0 8px">2. Antes de iniciar la demo, vacía todas las capas para mostrar Metabase en cero:</p>
      <pre>docker compose exec -T postgres psql -U postgres -d dw -f /sql/reset_demo.sql</pre>
      <p style="margin:12px 0 0">3. En Airflow (<code>http://localhost:8080</code>): despausa los 3 DAGs y ejecuta <strong>primero</strong> <code>dag_ckan_uva</code>; cuando termine, ejecuta <code>dag_feriados</code>. <code>dag_indicadores</code> se dispara solo y puebla Metabase (<code>http://localhost:3000</code>).</p>
    </section>

    <section class="card">
      <h2>Mapa DAR y KPIs (para el recorrido en vivo · 60% de la nota)</h2>
      <table>
        <thead>
          <tr>
            <th>Vista DAR</th>
            <th>Usuario</th>
            <th>Decisión</th>
            <th>KPIs / Contenido</th>
          </tr>
        </thead>
        <tbody>
          <tr>
            <td><strong>Dashboard</strong></td>
            <td>Gerente Comercial</td>
            <td>Presupuesto de compra y regiones prioritarias</td>
            <td>Semáforo KPI 1..5 y gráficos de tendencia anual</td>
          </tr>
          <tr>
            <td><strong>Analysis</strong></td>
            <td>Analista de Mercado</td>
            <td>Explicar desviaciones y ajustar ofertas por variedad/región</td>
            <td>Filtros de año, región y variedad; mensual, regional, feriado, CV</td>
          </tr>
          <tr>
            <td><strong>Reporting</strong></td>
            <td>Encargado de Compras / Admin de Datos</td>
            <td>Validar cotizaciones con respaldo y auditar cargas</td>
            <td>Registros de detalle exportables (CSV/XLSX/JSON), atípicos, <code>etl_audit</code> y <code>etl_fallas</code></td>
          </tr>
        </tbody>
      </table>
    </section>
  </main>
</body>
</html>`;
}

const server = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
  res.end(renderHtml());
});

server.listen(PORT, HOST, () => {
  console.log(`Guía de defensa E3 escuchando en http://${HOST}:${PORT}`);
});
