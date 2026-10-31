# Guía para el informe (PDF) y la presentación

Cada punto indica **qué evidencia sacar del proyecto**. La rúbrica pide capturas de Airflow, logs y consultas.

## Informe PDF
1. **Portada e introducción** — problema de gestión (ver README) y objetivo.
2. **Fuentes y justificación** — para cada API: institución, documentación, licencia (CC Attribution para Odepa → citar a Odepa), límites de uso, volumen (`total` por año), estabilidad (salida de `probe_ckan.py --repeticiones 5`), por qué se eligieron y **campo de cruce (fecha)**. Anota que los links no se repiten con otros grupos.
3. **Paso a paso**
   - Extracción: paginación `limit/offset`, timeouts, reintentos, 429/5xx (`etl/http_client.py`, `etl/ckan.py`), guardado en raw con `extraido_en`.
   - Transformación: tabla de transformaciones y validaciones (README §5) con ejemplos antes/después y los rechazos por motivo.
   - Carga y modelo: diagrama estrella (`dw`), DDL, idempotencia (`ON CONFLICT`) + prueba: ejecutar dos veces y mostrar la consulta 8 de `consultas_informe.sql`.
4. **DAGs y estrategia de ejecución** — diagrama de dependencias (captura de *Graph*), justificación de schedules, Connections/Variables, capturas de ejecuciones **exitosas y fallidas**, logs de reintentos y la tabla `audit.etl_fallas`.
5. **Indicadores** — tabla de definiciones (README §4) y resultados (consultas del punto 7 de `consultas_informe.sql`, con tabla o gráfico).
6. **Estrategia de datos (2–3 páginas)**
   - *Decisiones y usuarios:* compradores/productores/analistas de Odepa o una bodega; qué decisión apoya cada KPI.
   - *Calidad:* nulos (`pct_nulos`), duplicados, rechazos, atípicos, consistencia entre años (¿mismos campos?) y entre fuentes (fechas dentro de rango).
   - *Origen y linaje:* API → raw → staging → dw → mart, y cómo se transforma cada dato hasta el indicador.
   - *Frecuencia:* relación entre la actualización de la fuente (observada con `total`) y el schedule de los DAGs.
   - *Riesgos:* cambios de esquema o URL de la API, límites de uso, licencia, datos personales (no hay: son precios agregados), cobertura (solo Coquimbo–Biobío).
   - *Escalabilidad:* más fuentes (un DAG nuevo por API), más volumen (particionar `fact_precio_uva` por año, cargas incrementales), más KPIs, CeleryExecutor/Kubernetes.
7. **Información de carga** (de la auditoría): registros por tabla (consulta 1), % rechazos/nulos (consulta 2), tiempo por DAG (consulta 3).
8. **Análisis del proceso y conclusiones** — hallazgos al cargar, problemas y soluciones (ej.: columnas distintas entre años, formatos de número/fecha, `SIN INFORMACION`), fallas ocurridas y cómo respondió el diseño.

## Presentación (8–12 láminas, 8 minutos)
1. Problema y pregunta de gestión · 2. Fuentes y cruce · 3. Arquitectura (raw→staging→dw→mart) · 4. Diseño de DAGs · 5. Modelo de datos · 6. Extracción/transformación y calidad · 7. **Demo de falla controlada** (ver README §3) · 8. Indicadores y hallazgos · 9. Estrategia de datos · 10. Lecciones aprendidas.

Todos deben poder explicar **todo** (Python, Airflow y PostgreSQL): las preguntas individuales valen el 40 % de la Parte 2.

## Entrega
- Informe PDF + `.zip` (DAGs, scripts, DDL, README; **sin `.env` ni claves**) + presentación PPTX/PDF, **a más tardar el 01-11-2026**; exposición el **05-11-2026**.
