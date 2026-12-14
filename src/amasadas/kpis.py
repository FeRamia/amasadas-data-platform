"""Capa de consulta sobre gold: una sola fuente de verdad para la API, el MCP y el agente."""

from datetime import date

import polars as pl

from amasadas import lake
from amasadas.config import Settings, get_settings
from amasadas.models import AmasadaFueraTolerancia, KpiDia


def kpis_por_dia(
    planta_id: str | None = None,
    desde: date | None = None,
    hasta: date | None = None,
    settings: Settings | None = None,
) -> list[KpiDia]:
    s = settings or get_settings()
    df = lake.read(s.table("gold", "kpi_planta_dia"))
    if planta_id:
        df = df.filter(pl.col("planta_id") == planta_id)
    if desde:
        df = df.filter(pl.col("fecha") >= desde)
    if hasta:
        df = df.filter(pl.col("fecha") <= hasta)
    return [KpiDia.model_validate(r) for r in df.sort("planta_id", "fecha").iter_rows(named=True)]


def resumen_plantas(settings: Settings | None = None) -> list[dict[str, float | int | str]]:
    """KPIs agregados de todo el periodo por planta (ponderados por nº de amasadas)."""
    s = settings or get_settings()
    fact = lake.read(s.table("gold", "fact_amasada"))
    return (
        fact.group_by("planta_id")
        .agg(
            n_amasadas=pl.len(),
            m3_producidos=pl.col("volumen_m3").sum().round(1),
            desviacion_cemento_media_pct=pl.col("desviacion_cemento_pct").abs().mean().round(3),
            pct_fuera_tolerancia=(pl.col("fuera_tolerancia").mean() * 100).round(2),
        )
        .sort("planta_id")
        .to_dicts()
    )


def amasadas_fuera_tolerancia(
    planta_id: str | None = None, limite: int = 20, settings: Settings | None = None
) -> list[AmasadaFueraTolerancia]:
    s = settings or get_settings()
    fact = lake.read(s.table("gold", "fact_amasada"))
    receta = lake.read(s.table("gold", "dim_receta")).select("receta_sk", "receta_id")
    df = fact.filter(pl.col("fuera_tolerancia")).join(receta, on="receta_sk", how="left")
    if planta_id:
        df = df.filter(pl.col("planta_id") == planta_id)
    df = df.sort(pl.col("desviacion_cemento_pct").abs(), descending=True).head(limite)
    return [AmasadaFueraTolerancia.model_validate(r) for r in df.iter_rows(named=True)]


def historial_receta(receta_id: str, settings: Settings | None = None) -> list[dict[str, object]]:
    s = settings or get_settings()
    df = lake.read(s.table("gold", "dim_receta")).filter(pl.col("receta_id") == receta_id)
    return df.sort("valid_from").to_dicts()
