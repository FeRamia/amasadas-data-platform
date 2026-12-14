# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Bronze: ingesta cruda de amasadas
# MAGIC
# MAGIC Lee los ficheros JSON Lines del Volume con **Auto Loader** (`cloudFiles`) y los guarda tal cual
# MAGIC en una tabla Delta, añadiendo metadatos de linaje. Auto Loader recuerda qué ficheros ya procesó
# MAGIC (checkpoint), así que reejecutar el notebook no duplica datos.
# MAGIC
# MAGIC **Preparación (una vez):** crea el esquema y el volume, y sube `amasadas.jsonl`
# MAGIC (generado con `amasadas export`) a `/Volumes/workspace/amasadas/raw/landing/`.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS workspace.amasadas;
# MAGIC CREATE VOLUME IF NOT EXISTS workspace.amasadas.raw;

# COMMAND ----------

from pyspark.sql import functions as F

CATALOG, SCHEMA = "workspace", "amasadas"
LANDING = f"/Volumes/{CATALOG}/{SCHEMA}/raw/landing/"
CHECKPOINT = f"/Volumes/{CATALOG}/{SCHEMA}/raw/_checkpoints/bronze"

raw = (
    spark.readStream.format("cloudFiles")  # noqa: F821  (spark lo inyecta Databricks)
    .option("cloudFiles.format", "text")  # guardamos la línea JSON sin parsear: bronze = crudo
    .load(LANDING)
    .select(
        F.col("value").alias("payload"),
        F.col("_metadata.file_path").alias("_source_file"),
        F.current_timestamp().alias("_ingested_at"),
    )
)

(
    raw.writeStream.option("checkpointLocation", CHECKPOINT)
    .trigger(availableNow=True)  # procesa lo pendiente y para: modo batch incremental
    .toTable(f"{CATALOG}.{SCHEMA}.bronze_amasadas")
    .awaitTermination()
)

# COMMAND ----------

display(spark.table(f"{CATALOG}.{SCHEMA}.bronze_amasadas").limit(5))  # noqa: F821
