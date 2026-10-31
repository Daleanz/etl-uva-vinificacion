-- Esquemas del proyecto (arquitectura por capas)
CREATE SCHEMA IF NOT EXISTS raw;      -- datos crudos tal como llegan de la API
CREATE SCHEMA IF NOT EXISTS staging;  -- datos limpios y validados
CREATE SCHEMA IF NOT EXISTS dw;       -- modelo dimensional (hechos + dimensiones)
CREATE SCHEMA IF NOT EXISTS mart;     -- indicadores de gestion (KPIs)
CREATE SCHEMA IF NOT EXISTS audit;    -- auditoria de ejecuciones y fallas
