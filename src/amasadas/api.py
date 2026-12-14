"""API REST de KPIs de planta (FastAPI). Documentación interactiva en /docs."""

from datetime import date
from typing import Annotated

from fastapi import Depends, FastAPI, HTTPException, Query

from amasadas import kpis, lake
from amasadas.config import Settings, get_settings
from amasadas.models import AmasadaFueraTolerancia, KpiDia

app = FastAPI(title="Amasadas KPIs", version="0.1.0")

SettingsDep = Annotated[Settings, Depends(get_settings)]


def require_gold(s: SettingsDep) -> Settings:
    if not lake.exists(s.table("gold", "fact_amasada")):
        raise HTTPException(503, "La capa gold aún no existe: ejecuta 'amasadas pipeline'.")
    return s


GoldDep = Annotated[Settings, Depends(require_gold)]


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/kpis/diarios", response_model=list[KpiDia])
def kpis_diarios(
    s: GoldDep,
    planta_id: str | None = None,
    desde: date | None = None,
    hasta: date | None = None,
) -> list[KpiDia]:
    return kpis.kpis_por_dia(planta_id, desde, hasta, settings=s)


@app.get("/kpis/plantas")
def kpis_plantas(s: GoldDep) -> list[dict[str, float | int | str]]:
    return kpis.resumen_plantas(settings=s)


@app.get("/amasadas/fuera-tolerancia", response_model=list[AmasadaFueraTolerancia])
def fuera_tolerancia(
    s: GoldDep,
    planta_id: str | None = None,
    limite: Annotated[int, Query(ge=1, le=500)] = 20,
) -> list[AmasadaFueraTolerancia]:
    return kpis.amasadas_fuera_tolerancia(planta_id, limite, settings=s)


@app.get("/recetas/{receta_id}/historial")
def historial(receta_id: str, s: GoldDep) -> list[dict[str, object]]:
    rows = kpis.historial_receta(receta_id, settings=s)
    if not rows:
        raise HTTPException(404, f"Receta {receta_id} no encontrada")
    return rows
