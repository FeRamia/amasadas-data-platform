# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Silver: limpieza, validación y deduplicado
# MAGIC
# MAGIC - Parsea el JSON con un esquema explícito (contrato del evento).
# MAGIC - Reglas de calidad: lo que no cumple va a una tabla de **cuarentena**, no se pierde.
# MAGIC - Deduplica por `amasada_id` y escribe con **MERGE** (idempotente).

# COMMAND ----------

from delta.tables import DeltaTable
from pyspark.sql import Window
from pyspark.sql import functions as F

CATALOG, SCHEMA = "workspace", "amasadas"
TOLERANCIA_PCT = 2.0
T = lambda name: f"{CATALOG}.{SCHEMA}.{name}"  # noqa: E731

schema = """
  amasada_id STRING, planta_id STRING, receta_id STRING, cliente_id STRING,
  ts_inicio TIMESTAMP, ts_fin TIMESTAMP, volumen_m3 DOUBLE,
  cemento_kg_consigna DOUBLE, cemento_kg_real DOUBLE, agua_l_consigna DOUBLE, agua_l_real DOUBLE,
  arido_kg_real DOUBLE, aditivo_kg_real DOUBLE, temperatura_c DOUBLE
"""

parsed = (
    spark.table(T("bronze_amasadas"))  # noqa: F821
    .withColumn("e", F.from_json("payload", schema))
    .select("e.*", "payload", "_ingested_at")
)

reglas = {
    "id_nulo": F.col("amasada_id").isNull(),
    "volumen_invalido": (F.col("volumen_m3") <= 0) | (F.col("volumen_m3") > 12),
    "cemento_negativo": F.col("cemento_kg_real") < 0,
    "fin_antes_de_inicio": F.col("ts_fin") <= F.col("ts_inicio"),
}
error = F.coalesce(*[F.when(cond, F.lit(nombre)) for nombre, cond in reglas.items()])
parsed = parsed.withColumn("error", error)

# Cuarentena: auditable, se puede revisar y reprocesar.
parsed.filter("error IS NOT NULL").select("payload", "error", "_ingested_at").write.mode(
    "overwrite"
).saveAsTable(T("silver_amasadas_cuarentena"))

w = Window.partitionBy("amasada_id").orderBy(F.col("_ingested_at").desc())
silver = (
    parsed.filter("error IS NULL")
    .withColumn("rn", F.row_number().over(w))
    .filter("rn = 1")
    .drop("rn", "error", "payload")
    .withColumn("fecha", F.to_date("ts_inicio"))
    .withColumn("duracion_s", F.col("ts_fin").cast("long") - F.col("ts_inicio").cast("long"))
    .withColumn("cemento_kg_m3_consigna", F.round(F.col("cemento_kg_consigna") / F.col("volumen_m3"), 1))
    .withColumn(
        "desviacion_cemento_pct",
        F.round((F.col("cemento_kg_real") - F.col("cemento_kg_consigna")) / F.col("cemento_kg_consigna") * 100, 3),
    )
    .withColumn("fuera_tolerancia", F.abs("desviacion_cemento_pct") > TOLERANCIA_PCT)
)

# COMMAND ----------

if not spark.catalog.tableExists(T("silver_amasadas")):  # noqa: F821
    silver.write.saveAsTable(T("silver_amasadas"))
else:
    (
        DeltaTable.forName(spark, T("silver_amasadas"))  # noqa: F821
        .alias("t")
        .merge(silver.alias("s"), "t.amasada_id = s.amasada_id")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Delta guarda el historial de versiones: auditoría y "time travel".
# MAGIC DESCRIBE HISTORY workspace.amasadas.silver_amasadas;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT error, count(*) AS n FROM workspace.amasadas.silver_amasadas_cuarentena GROUP BY error;
