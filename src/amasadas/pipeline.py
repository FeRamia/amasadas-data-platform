"""Arquitectura medallion: bronze (crudo) -> silver (limpio) -> gold (modelo en estrella + KPIs).

Las transformaciones son funciones puras DataFrame -> DataFrame para poder testearlas sin disco.
La función run() las encadena leyendo y escribiendo tablas Delta.
"""

import json
from datetime import UTC, datetime
from typing import Any

import polars as pl
from pydantic import ValidationError

from amasadas import lake
from amasadas.config import Settings, get_settings
from amasadas.models import AmasadaEvent

BRONZE_SCHEMA = {
    "payload": pl.String,
    "_topic": pl.String,
    "_partition": pl.Int32,
    "_offset": pl.Int64,
    "_ingested_at": pl.Datetime("us", "UTC"),
}
BRONZE_KEYS = ["_topic", "_partition", "_offset"]


# ---------------------------------------------------------------- bronze
def to_bronze(
    eventos: list[dict[str, Any]], topic: str, partition: int, offsets: list[int]
) -> pl.DataFrame:
    """Bronze guarda el mensaje tal cual llegó + metadatos de origen (linaje y reprocesado)."""
    now = datetime.now(UTC)
    return pl.DataFrame(
        {
            "payload": [json.dumps(e, default=str) for e in eventos],
            "_topic": [topic] * len(eventos),
            "_partition": [partition] * len(eventos),
            "_offset": offsets,
            "_ingested_at": [now] * len(eventos),
        },
        schema=BRONZE_SCHEMA,
    )


# ---------------------------------------------------------------- silver
SILVER_SCHEMA = {
    "amasada_id": pl.String,
    "planta_id": pl.String,
    "receta_id": pl.String,
    "cliente_id": pl.String,
    "ts_inicio": pl.Datetime("us", "UTC"),
    "ts_fin": pl.Datetime("us", "UTC"),
    "volumen_m3": pl.Float64,
    "cemento_kg_consigna": pl.Float64,
    "cemento_kg_real": pl.Float64,
    "agua_l_consigna": pl.Float64,
    "agua_l_real": pl.Float64,
    "arido_kg_real": pl.Float64,
    "aditivo_kg_real": pl.Float64,
    "temperatura_c": pl.Float64,
    "_ingested_at": pl.Datetime("us", "UTC"),
}


def bronze_to_silver(
    bronze: pl.DataFrame, tolerancia_pct: float
) -> tuple[pl.DataFrame, pl.DataFrame]:
    """Valida con Pydantic, aparta rechazados (cuarentena), deduplica y añade derivadas."""
    validos: list[dict[str, Any]] = []
    rechazados: list[dict[str, Any]] = []
    for row in bronze.select("payload", "_ingested_at").iter_rows(named=True):
        try:
            ev = AmasadaEvent.model_validate_json(row["payload"])
            validos.append({**ev.model_dump(), "_ingested_at": row["_ingested_at"]})
        except ValidationError as exc:
            err = exc.errors()[0]
            rechazados.append(
                {
                    "payload": row["payload"],
                    "error": f"{'.'.join(map(str, err['loc']))}: {err['msg']}",
                    "_ingested_at": row["_ingested_at"],
                }
            )

    silver = (
        pl.DataFrame(validos, schema=SILVER_SCHEMA)
        .sort("_ingested_at")
        .unique(subset="amasada_id", keep="last", maintain_order=True)
        .with_columns(
            fecha=pl.col("ts_inicio").dt.date(),
            duracion_s=(pl.col("ts_fin") - pl.col("ts_inicio")).dt.total_seconds(),
            cemento_kg_m3_consigna=(pl.col("cemento_kg_consigna") / pl.col("volumen_m3")).round(1),
            desviacion_cemento_pct=(
                (pl.col("cemento_kg_real") - pl.col("cemento_kg_consigna"))
                / pl.col("cemento_kg_consigna")
                * 100
            ).round(3),
        )
        .with_columns(fuera_tolerancia=pl.col("desviacion_cemento_pct").abs() > tolerancia_pct)
    )
    cuarentena = pl.DataFrame(
        rechazados,
        schema={"payload": pl.String, "error": pl.String, "_ingested_at": pl.Datetime("us", "UTC")},
    )
    return silver, cuarentena


# ---------------------------------------------------------------- gold
DIM_RECETA_SCHEMA = {
    "receta_sk": pl.Int64,
    "receta_id": pl.String,
    "cemento_kg_m3": pl.Float64,
    "valid_from": pl.Datetime("us", "UTC"),
    "valid_to": pl.Datetime("us", "UTC"),
    "is_current": pl.Boolean,
}


def cambios_receta(silver: pl.DataFrame) -> pl.DataFrame:
    """Detecta cada cambio de dosificación por receta (puntos de cambio ordenados en el tiempo)."""
    return (
        silver.sort("ts_inicio")
        .select("receta_id", pl.col("cemento_kg_m3_consigna").alias("cemento_kg_m3"), "ts_inicio")
        .with_columns(prev=pl.col("cemento_kg_m3").shift(1).over("receta_id"))
        .filter(pl.col("prev").is_null() | (pl.col("prev") != pl.col("cemento_kg_m3")))
        .select("receta_id", "cemento_kg_m3", pl.col("ts_inicio").alias("valid_from"))
    )


def scd2_merge(actual: pl.DataFrame | None, cambios: pl.DataFrame) -> pl.DataFrame:
    """SCD tipo 2: si cambia un atributo se cierra la versión vigente y se abre otra nueva.

    Mantiene la historia: los hechos antiguos siguen apuntando a la versión que estaba vigente.
    """
    filas = [] if actual is None else actual.to_dicts()
    next_sk = max((f["receta_sk"] for f in filas), default=0) + 1
    for c in cambios.sort("valid_from").iter_rows(named=True):
        vigente = next(
            (f for f in filas if f["receta_id"] == c["receta_id"] and f["is_current"]), None
        )
        if vigente is not None:
            if (
                vigente["cemento_kg_m3"] == c["cemento_kg_m3"]
                or c["valid_from"] <= vigente["valid_from"]
            ):
                continue  # sin cambios, o cambio ya procesado (idempotencia)
            vigente["valid_to"] = c["valid_from"]
            vigente["is_current"] = False
        filas.append(
            {
                "receta_sk": next_sk,
                "receta_id": c["receta_id"],
                "cemento_kg_m3": c["cemento_kg_m3"],
                "valid_from": c["valid_from"],
                "valid_to": None,
                "is_current": True,
            }
        )
        next_sk += 1
    return pl.DataFrame(filas, schema=DIM_RECETA_SCHEMA).sort("receta_id", "valid_from")


def build_dim_fecha(silver: pl.DataFrame) -> pl.DataFrame:
    fechas = pl.date_range(silver["fecha"].min(), silver["fecha"].max(), eager=True)
    return pl.DataFrame({"fecha": fechas}).with_columns(
        fecha_sk=pl.col("fecha").dt.strftime("%Y%m%d").cast(pl.Int32),
        anio=pl.col("fecha").dt.year(),
        mes=pl.col("fecha").dt.month(),
        dia_semana=pl.col("fecha").dt.weekday(),
        es_fin_de_semana=pl.col("fecha").dt.weekday() >= 6,
    )


def build_fact(silver: pl.DataFrame, dim_receta: pl.DataFrame) -> pl.DataFrame:
    """Tabla de hechos a grano 'una fila por amasada', con FK a la versión de receta vigente."""
    return (
        silver.sort("ts_inicio")
        .join_asof(
            dim_receta.select("receta_sk", "receta_id", "valid_from").sort("valid_from"),
            left_on="ts_inicio",
            right_on="valid_from",
            by="receta_id",
            strategy="backward",
            check_sortedness=False,  # ya ordenado por ts_inicio; polars no puede verificarlo con by
        )
        .select(
            "amasada_id",
            pl.col("fecha").dt.strftime("%Y%m%d").cast(pl.Int32).alias("fecha_sk"),
            "planta_id",
            "receta_sk",
            "cliente_id",
            "ts_inicio",
            "volumen_m3",
            "cemento_kg_consigna",
            "cemento_kg_real",
            "desviacion_cemento_pct",
            "fuera_tolerancia",
            "duracion_s",
        )
    )


def build_kpi_planta_dia(fact: pl.DataFrame, dim_fecha: pl.DataFrame) -> pl.DataFrame:
    return (
        fact.join(dim_fecha.select("fecha_sk", "fecha"), on="fecha_sk")
        .group_by("planta_id", "fecha")
        .agg(
            n_amasadas=pl.len(),
            m3_producidos=pl.col("volumen_m3").sum().round(1),
            ciclo_medio_s=pl.col("duracion_s").mean().round(1),
            desviacion_cemento_media_pct=pl.col("desviacion_cemento_pct").abs().mean().round(3),
            pct_fuera_tolerancia=(pl.col("fuera_tolerancia").mean() * 100).round(2),
        )
        .sort("planta_id", "fecha")
    )


# ---------------------------------------------------------------- orquestación
def run(settings: Settings | None = None) -> dict[str, int]:
    s = settings or get_settings()
    bronze_path = s.table("bronze", "amasadas")
    if not lake.exists(bronze_path):
        raise RuntimeError(
            f"No hay bronze en {bronze_path}. Ejecuta antes 'amasadas seed' o 'consume'."
        )

    silver, cuarentena = bronze_to_silver(lake.read(bronze_path), s.tolerancia_cemento_pct)
    lake.merge(silver, s.table("silver", "amasadas"), keys=["amasada_id"])
    lake.overwrite(cuarentena, s.table("silver", "amasadas_cuarentena"))

    silver = lake.read(s.table("silver", "amasadas"))
    dim_path = s.table("gold", "dim_receta")
    dim_receta = scd2_merge(
        lake.read(dim_path) if lake.exists(dim_path) else None, cambios_receta(silver)
    )
    dim_fecha = build_dim_fecha(silver)
    dim_planta = silver.select("planta_id").unique().sort("planta_id")
    fact = build_fact(silver, dim_receta)
    kpis = build_kpi_planta_dia(fact, dim_fecha)

    lake.overwrite(dim_receta, dim_path)
    lake.overwrite(dim_fecha, s.table("gold", "dim_fecha"))
    lake.overwrite(dim_planta, s.table("gold", "dim_planta"))
    lake.merge(fact, s.table("gold", "fact_amasada"), keys=["amasada_id"])
    lake.overwrite(kpis, s.table("gold", "kpi_planta_dia"))

    return {
        "bronze": lake.read(bronze_path).height,
        "silver": silver.height,
        "cuarentena": cuarentena.height,
        "dim_receta_versiones": dim_receta.height,
        "fact_amasada": fact.height,
        "kpi_planta_dia": kpis.height,
    }
