from datetime import UTC, datetime

import polars as pl

from amasadas import lake
from amasadas.generator import generar_amasadas
from amasadas.pipeline import (
    bronze_to_silver,
    build_dim_fecha,
    build_fact,
    cambios_receta,
    run,
    scd2_merge,
    to_bronze,
)
from amasadas.streaming import seed_bronze


def _silver(n: int = 800):
    eventos = list(generar_amasadas(n))
    bronze = to_bronze(eventos, "t", 0, list(range(len(eventos))))
    return eventos, *bronze_to_silver(bronze, tolerancia_pct=2.0)


def test_silver_deduplica_y_pone_en_cuarentena():
    eventos, silver, cuarentena = _silver()
    ids_unicos = {e["amasada_id"] for e in eventos}
    assert cuarentena.height > 0  # hay lecturas imposibles
    assert silver["amasada_id"].is_unique().all()
    assert silver.height + cuarentena.height <= len(eventos)
    assert silver.height < len(ids_unicos) + 1


def test_desviacion_y_tolerancia():
    _, silver, _ = _silver()
    fila = silver.row(0, named=True)
    esperado = (fila["cemento_kg_real"] - fila["cemento_kg_consigna"]) / fila["cemento_kg_consigna"]
    assert abs(fila["desviacion_cemento_pct"] - esperado * 100) < 0.01
    assert (silver["fuera_tolerancia"] == (silver["desviacion_cemento_pct"].abs() > 2.0)).all()


def test_scd2_detecta_cambio_de_receta():
    _, silver, _ = _silver(2000)
    dim = scd2_merge(None, cambios_receta(silver))
    ha25 = dim.filter(pl.col("receta_id") == "HA-25").sort("valid_from")
    assert ha25["cemento_kg_m3"].to_list() == [300.0, 310.0]
    assert ha25["is_current"].to_list() == [False, True]
    assert ha25["valid_to"][0] == ha25["valid_from"][1]
    # Las demás recetas no cambian: una sola versión vigente.
    assert dim.filter(pl.col("receta_id") != "HA-25")["is_current"].all()


def test_scd2_es_idempotente():
    _, silver, _ = _silver(2000)
    cambios = cambios_receta(silver)
    una = scd2_merge(None, cambios)
    dos = scd2_merge(una, cambios)
    assert una.equals(dos)


def test_fact_apunta_a_la_version_vigente():
    _, silver, _ = _silver(2000)
    dim = scd2_merge(None, cambios_receta(silver))
    fact = build_fact(silver, dim)
    assert fact.height == silver.height
    assert fact["receta_sk"].null_count() == 0
    sk_nueva = dim.filter((pl.col("receta_id") == "HA-25") & pl.col("is_current"))["receta_sk"][0]
    desde = dim.filter(pl.col("receta_sk") == sk_nueva)["valid_from"][0]
    tardias = fact.filter(pl.col("receta_sk") == sk_nueva)
    assert (tardias["ts_inicio"] >= desde).all()


def test_dim_fecha_cubre_el_rango():
    _, silver, _ = _silver()
    dim = build_dim_fecha(silver)
    assert dim["fecha"].min() == silver["fecha"].min()
    assert dim["fecha_sk"].is_unique().all()


def test_pipeline_completo_es_idempotente(settings):
    seed_bronze(1000, settings=settings)
    primero = run(settings)
    seed_bronze(1000, settings=settings)  # mismo lote otra vez (reintento)
    segundo = run(settings)
    assert primero == segundo
    assert lake.read(settings.table("gold", "fact_amasada")).height == primero["silver"]


def test_to_bronze_conserva_linaje():
    df = to_bronze([{"a": 1}], "amasadas.raw", 2, [41])
    fila = df.row(0, named=True)
    assert (fila["_topic"], fila["_partition"], fila["_offset"]) == ("amasadas.raw", 2, 41)
    assert fila["_ingested_at"] <= datetime.now(UTC)
