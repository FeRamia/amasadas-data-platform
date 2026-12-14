"""Generador sintético de amasadas, con 'suciedad' realista para que el pipeline tenga trabajo.

Sustituye este módulo por la lectura de tus datos reales (CSV o BBDD) cuando quieras:
basta con producir diccionarios con los campos de AmasadaEvent.
"""

import random
import uuid
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from typing import Any

PLANTAS = ["PL01", "PL02", "PL03"]
CLIENTES = ["C001", "C002", "C003", "C004", "C005", None]

# Dosificación por m3. HA-25 cambia de dosificación a mitad del periodo -> ejemplo de SCD tipo 2.
RECETAS: dict[str, dict[str, float]] = {
    "HA-25": {"cemento": 300, "agua": 180, "arido": 1900, "aditivo": 2.5},
    "HA-30": {"cemento": 330, "agua": 175, "arido": 1880, "aditivo": 3.0},
    "HM-20": {"cemento": 250, "agua": 185, "arido": 1950, "aditivo": 1.5},
}
CAMBIO_RECETA = {"receta_id": "HA-25", "cemento": 310, "dias_desde_inicio": 15}


def _dosificacion(receta_id: str, ts: datetime, inicio: datetime) -> dict[str, float]:
    base = dict(RECETAS[receta_id])
    cambio_en = inicio + timedelta(days=CAMBIO_RECETA["dias_desde_inicio"])
    if receta_id == CAMBIO_RECETA["receta_id"] and ts >= cambio_en:
        base["cemento"] = CAMBIO_RECETA["cemento"]
    return base


def generar_amasadas(
    n: int, inicio: datetime | None = None, seed: int = 42, dirty: bool = True
) -> Iterator[dict[str, Any]]:
    """Genera n amasadas repartidas en 30 días. Con dirty=True mete duplicados y errores."""
    rng = random.Random(seed)
    inicio = inicio or datetime(2026, 11, 1, 6, 0, tzinfo=UTC)
    paso = timedelta(days=30) / max(n, 1)
    ultimo: dict[str, Any] | None = None

    for i in range(n):
        ts = inicio + paso * i
        receta_id = rng.choice(list(RECETAS))
        dos = _dosificacion(receta_id, ts, inicio)
        vol = round(rng.choice([1.0, 2.0, 3.0, 4.0]), 1)
        # Deriva de báscula: la PL03 dosifica peor que las demás.
        sigma = 0.025 if rng.random() < 0.3 else 0.008
        cemento_consigna = dos["cemento"] * vol
        agua_consigna = dos["agua"] * vol
        evento: dict[str, Any] = {
            "amasada_id": str(uuid.UUID(int=rng.getrandbits(128))),
            "planta_id": (planta := rng.choice(PLANTAS)),
            "receta_id": receta_id,
            "cliente_id": rng.choice(CLIENTES),
            "ts_inicio": ts.isoformat(),
            "ts_fin": (ts + timedelta(seconds=rng.randint(70, 140))).isoformat(),
            "volumen_m3": vol,
            "cemento_kg_consigna": round(cemento_consigna, 1),
            "cemento_kg_real": round(
                cemento_consigna * rng.gauss(1, sigma * (2 if planta == "PL03" else 1)), 1
            ),
            "agua_l_consigna": round(agua_consigna, 1),
            "agua_l_real": round(agua_consigna * rng.gauss(1, 0.01), 1),
            "arido_kg_real": round(dos["arido"] * vol * rng.gauss(1, 0.005), 1),
            "aditivo_kg_real": round(dos["aditivo"] * vol * rng.gauss(1, 0.02), 2),
            "temperatura_c": round(rng.gauss(18, 5), 1),
        }

        if dirty:
            r = rng.random()
            if r < 0.01:
                evento["temperatura_c"] = None  # sensor caído
            elif r < 0.015:
                evento["cemento_kg_real"] = -1.0  # lectura imposible
            if ultimo is not None and rng.random() < 0.02:
                yield dict(ultimo)  # reenvío del PLC: duplicado exacto
        ultimo = evento
        yield evento
