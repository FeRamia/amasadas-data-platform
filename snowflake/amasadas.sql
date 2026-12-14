-- =====================================================================================
-- El mismo modelo medallion en Snowflake (cuenta de prueba gratuita de 30 días).
-- Ejecuta el script por bloques en una worksheet. Sube amasadas.jsonl al stage desde la UI
-- (Data > Add data > Load files into a stage) o con:  PUT file://data/amasadas.jsonl @raw_stage;
-- =====================================================================================

CREATE WAREHOUSE IF NOT EXISTS wh_demo WAREHOUSE_SIZE = XSMALL AUTO_SUSPEND = 60 AUTO_RESUME = TRUE;
CREATE DATABASE IF NOT EXISTS amasadas;
CREATE SCHEMA IF NOT EXISTS amasadas.lake;
USE SCHEMA amasadas.lake;

CREATE FILE FORMAT IF NOT EXISTS ff_jsonl TYPE = JSON;
CREATE STAGE IF NOT EXISTS raw_stage FILE_FORMAT = ff_jsonl;

-- ------------------------------------------------------------------ BRONZE (VARIANT crudo)
CREATE TABLE IF NOT EXISTS bronze_amasadas (
  payload      VARIANT,
  source_file  STRING,
  ingested_at  TIMESTAMP_TZ DEFAULT CURRENT_TIMESTAMP()
);

-- COPY INTO recuerda los ficheros ya cargados (64 días): reejecutarlo no duplica.
COPY INTO bronze_amasadas (payload, source_file)
FROM (SELECT $1, METADATA$FILENAME FROM @raw_stage);

-- ------------------------------------------------------------------ SILVER
CREATE OR REPLACE TABLE silver_amasadas AS
SELECT
  payload:amasada_id::STRING                      AS amasada_id,
  payload:planta_id::STRING                       AS planta_id,
  payload:receta_id::STRING                       AS receta_id,
  payload:cliente_id::STRING                      AS cliente_id,
  payload:ts_inicio::TIMESTAMP_TZ                 AS ts_inicio,
  payload:ts_fin::TIMESTAMP_TZ                    AS ts_fin,
  payload:volumen_m3::FLOAT                       AS volumen_m3,
  payload:cemento_kg_consigna::FLOAT              AS cemento_kg_consigna,
  payload:cemento_kg_real::FLOAT                  AS cemento_kg_real,
  ts_inicio::DATE                                 AS fecha,
  DATEDIFF('second', ts_inicio, ts_fin)           AS duracion_s,
  ROUND(cemento_kg_consigna / volumen_m3, 1)      AS cemento_kg_m3_consigna,
  ROUND((cemento_kg_real - cemento_kg_consigna) / cemento_kg_consigna * 100, 3) AS desviacion_cemento_pct,
  ABS(desviacion_cemento_pct) > 2                 AS fuera_tolerancia
FROM bronze_amasadas
WHERE payload:cemento_kg_real::FLOAT >= 0
  AND payload:volumen_m3::FLOAT > 0
-- QUALIFY: deduplicado en una línea (nos quedamos con la última ingesta de cada amasada).
QUALIFY ROW_NUMBER() OVER (PARTITION BY amasada_id ORDER BY ingested_at DESC) = 1;

-- ------------------------------------------------------------------ GOLD: dim_receta SCD2
CREATE TABLE IF NOT EXISTS dim_receta (
  receta_sk     NUMBER AUTOINCREMENT,
  receta_id     STRING,
  cemento_kg_m3 FLOAT,
  valid_from    TIMESTAMP_TZ,
  valid_to      TIMESTAMP_TZ,
  is_current    BOOLEAN
);

MERGE INTO dim_receta t
USING (
  SELECT receta_id, cemento_kg_m3, valid_from,
         LEAD(valid_from) OVER (PARTITION BY receta_id ORDER BY valid_from) AS valid_to
  FROM (
    SELECT receta_id, cemento_kg_m3_consigna AS cemento_kg_m3, ts_inicio AS valid_from,
           LAG(cemento_kg_m3_consigna) OVER (PARTITION BY receta_id ORDER BY ts_inicio) AS prev
    FROM silver_amasadas
  )
  WHERE prev IS NULL OR prev <> cemento_kg_m3
) s
ON t.receta_id = s.receta_id AND t.valid_from = s.valid_from
WHEN MATCHED AND NOT EQUAL_NULL(t.valid_to, s.valid_to) THEN
  UPDATE SET valid_to = s.valid_to, is_current = s.valid_to IS NULL
WHEN NOT MATCHED THEN
  INSERT (receta_id, cemento_kg_m3, valid_from, valid_to, is_current)
  VALUES (s.receta_id, s.cemento_kg_m3, s.valid_from, s.valid_to, s.valid_to IS NULL);

-- ------------------------------------------------------------------ GOLD: hechos y KPIs
CREATE OR REPLACE TABLE fact_amasada AS
SELECT s.amasada_id, TO_NUMBER(TO_CHAR(s.fecha, 'YYYYMMDD')) AS fecha_sk, s.planta_id,
       r.receta_sk, s.cliente_id, s.ts_inicio, s.volumen_m3, s.cemento_kg_consigna,
       s.cemento_kg_real, s.desviacion_cemento_pct, s.fuera_tolerancia, s.duracion_s
FROM silver_amasadas s
JOIN dim_receta r
  ON r.receta_id = s.receta_id
 AND s.ts_inicio >= r.valid_from
 AND (r.valid_to IS NULL OR s.ts_inicio < r.valid_to);

CREATE OR REPLACE VIEW kpi_planta AS
SELECT planta_id,
       COUNT(*)                                              AS n_amasadas,
       ROUND(SUM(volumen_m3), 1)                             AS m3_producidos,
       ROUND(AVG(ABS(desviacion_cemento_pct)), 3)            AS desviacion_cemento_media_pct,
       ROUND(AVG(IFF(fuera_tolerancia, 1, 0)) * 100, 2)      AS pct_fuera_tolerancia
FROM fact_amasada
GROUP BY planta_id
ORDER BY pct_fuera_tolerancia DESC;

SELECT * FROM kpi_planta;

-- ------------------------------------------------------------------ Extra para la entrevista
-- Time Travel: cómo estaba la tabla hace 5 minutos.
-- SELECT COUNT(*) FROM fact_amasada AT (OFFSET => -60*5);
--
-- Incremental "a lo Snowflake": un STREAM captura los cambios de bronze y una TASK los procesa.
-- CREATE STREAM bronze_stream ON TABLE bronze_amasadas;
-- CREATE TASK t_silver WAREHOUSE = wh_demo SCHEDULE = '5 MINUTE'
--   WHEN SYSTEM$STREAM_HAS_DATA('bronze_stream')
--   AS MERGE INTO silver_amasadas ... USING bronze_stream ...;
--
-- Limpieza al terminar: ALTER WAREHOUSE wh_demo SUSPEND;
