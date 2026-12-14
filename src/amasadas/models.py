"""Contrato del evento 'amasada' (lo que publica el PLC) y modelos de respuesta de la API."""

from datetime import date, datetime

from pydantic import BaseModel, Field, model_validator


class AmasadaEvent(BaseModel):
    """Evento crudo que emite la planta al terminar cada amasada."""

    amasada_id: str = Field(min_length=1, description="Identificador único de la amasada")
    planta_id: str
    receta_id: str
    cliente_id: str | None = None
    ts_inicio: datetime
    ts_fin: datetime
    volumen_m3: float = Field(gt=0, le=12)
    cemento_kg_consigna: float = Field(ge=0)
    cemento_kg_real: float = Field(ge=0)
    agua_l_consigna: float = Field(ge=0)
    agua_l_real: float = Field(ge=0)
    arido_kg_real: float = Field(ge=0)
    aditivo_kg_real: float = Field(ge=0)
    temperatura_c: float | None = Field(default=None, ge=-20, le=60)

    @model_validator(mode="after")
    def fin_posterior_a_inicio(self) -> "AmasadaEvent":
        if self.ts_fin <= self.ts_inicio:
            raise ValueError("ts_fin debe ser posterior a ts_inicio")
        return self


class KpiDia(BaseModel):
    planta_id: str
    fecha: date
    n_amasadas: int
    m3_producidos: float
    ciclo_medio_s: float
    desviacion_cemento_media_pct: float
    pct_fuera_tolerancia: float


class AmasadaFueraTolerancia(BaseModel):
    amasada_id: str
    planta_id: str
    receta_id: str
    ts_inicio: datetime
    desviacion_cemento_pct: float
