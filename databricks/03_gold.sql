-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 03 · Gold: modelo en estrella + KPIs (SQL puro)
-- MAGIC
-- MAGIC - `dim_receta` como **SCD tipo 2** con `MERGE` (cierra la versión vigente y abre otra nueva).
-- MAGIC - `fact_amasada` a grano "una fila por amasada", apuntando a la versión de receta vigente.
-- MAGIC - `kpi_planta_dia`: agregado listo para la API y los dashboards.

-- COMMAND ----------

USE CATALOG workspace;
USE SCHEMA amasadas;

CREATE TABLE IF NOT EXISTS dim_receta (
  receta_sk     BIGINT GENERATED ALWAYS AS IDENTITY,
  receta_id     STRING,
  cemento_kg_m3 DOUBLE,
  valid_from    TIMESTAMP,
  valid_to      TIMESTAMP,
  is_current    BOOLEAN
);

-- COMMAND ----------

-- Cambios de dosificación detectados en silver (un registro por cambio).
CREATE OR REPLACE TEMP VIEW cambios_receta AS
SELECT receta_id, cemento_kg_m3, valid_from
FROM (
  SELECT receta_id,
         cemento_kg_m3_consigna AS cemento_kg_m3,
         ts_inicio AS valid_from,
         LAG(cemento_kg_m3_consigna) OVER (PARTITION BY receta_id ORDER BY ts_inicio) AS prev
  FROM silver_amasadas
)
WHERE prev IS NULL OR prev <> cemento_kg_m3;

-- COMMAND ----------

-- SCD2: cada cambio es una versión; valid_to = inicio de la siguiente versión.
-- MERGE por (receta_id, valid_from): inserta versiones nuevas y cierra la que deja de estar vigente.
-- Reejecutarlo con los mismos datos no cambia nada (idempotente) y receta_sk se mantiene estable.
MERGE INTO dim_receta t
USING (
  SELECT receta_id, cemento_kg_m3, valid_from,
         LEAD(valid_from) OVER (PARTITION BY receta_id ORDER BY valid_from) AS valid_to
  FROM cambios_receta
) s
ON t.receta_id = s.receta_id AND t.valid_from = s.valid_from
WHEN MATCHED AND NOT (t.valid_to <=> s.valid_to) THEN
  UPDATE SET t.valid_to = s.valid_to, t.is_current = s.valid_to IS NULL
WHEN NOT MATCHED THEN
  INSERT (receta_id, cemento_kg_m3, valid_from, valid_to, is_current)
  VALUES (s.receta_id, s.cemento_kg_m3, s.valid_from, s.valid_to, s.valid_to IS NULL);

-- COMMAND ----------

SELECT * FROM dim_receta ORDER BY receta_id, valid_from;

-- COMMAND ----------

CREATE OR REPLACE TABLE dim_fecha AS
SELECT CAST(date_format(fecha, 'yyyyMMdd') AS INT) AS fecha_sk,
       fecha, year(fecha) AS anio, month(fecha) AS mes,
       dayofweek(fecha) AS dia_semana, dayofweek(fecha) IN (1, 7) AS es_fin_de_semana
FROM (SELECT explode(sequence(min(fecha), max(fecha), INTERVAL 1 DAY)) AS fecha FROM silver_amasadas);

CREATE OR REPLACE TABLE dim_planta AS SELECT DISTINCT planta_id FROM silver_amasadas;

-- COMMAND ----------

CREATE OR REPLACE TABLE fact_amasada AS
SELECT s.amasada_id,
       CAST(date_format(s.fecha, 'yyyyMMdd') AS INT) AS fecha_sk,
       s.planta_id,
       r.receta_sk,
       s.cliente_id,
       s.ts_inicio,
       s.volumen_m3,
       s.cemento_kg_consigna,
       s.cemento_kg_real,
       s.desviacion_cemento_pct,
       s.fuera_tolerancia,
       s.duracion_s
FROM silver_amasadas s
JOIN dim_receta r
  ON r.receta_id = s.receta_id
 AND s.ts_inicio >= r.valid_from
 AND (r.valid_to IS NULL OR s.ts_inicio < r.valid_to);

-- COMMAND ----------

CREATE OR REPLACE TABLE kpi_planta_dia AS
SELECT f.planta_id, d.fecha,
       count(*)                                         AS n_amasadas,
       round(sum(f.volumen_m3), 1)                      AS m3_producidos,
       round(avg(f.duracion_s), 1)                      AS ciclo_medio_s,
       round(avg(abs(f.desviacion_cemento_pct)), 3)     AS desviacion_cemento_media_pct,
       round(avg(CAST(f.fuera_tolerancia AS INT)) * 100, 2) AS pct_fuera_tolerancia
FROM fact_amasada f JOIN dim_fecha d USING (fecha_sk)
GROUP BY f.planta_id, d.fecha;

-- COMMAND ----------

-- La pregunta de negocio: ¿qué planta dosifica peor?
SELECT planta_id,
       sum(n_amasadas) AS amasadas,
       round(sum(pct_fuera_tolerancia * n_amasadas) / sum(n_amasadas), 2) AS pct_fuera_tolerancia
FROM kpi_planta_dia
GROUP BY planta_id
ORDER BY pct_fuera_tolerancia DESC;

-- COMMAND ----------

-- Mantenimiento Delta: compacta ficheros pequeños y ordena por las columnas de filtro habituales.
OPTIMIZE fact_amasada ZORDER BY (planta_id, fecha_sk);
