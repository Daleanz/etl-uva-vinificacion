-- Actualiza las banderas de feriado en dw.dim_tiempo para el rango de anios cargado.
-- Parametros: %(anio_desde)s y %(anio_hasta)s
UPDATE dw.dim_tiempo
   SET es_feriado = FALSE, nombre_feriado = NULL
 WHERE anio BETWEEN %(anio_desde)s AND %(anio_hasta)s;
-- @@
UPDATE dw.dim_tiempo t
   SET es_feriado = TRUE, nombre_feriado = f.nombre
  FROM staging.feriados f
 WHERE t.fecha = f.fecha
   AND t.anio BETWEEN %(anio_desde)s AND %(anio_hasta)s;
