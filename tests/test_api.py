import pytest
from fastapi.testclient import TestClient

from amasadas.api import app
from amasadas.config import get_settings


@pytest.fixture
def client(lake_con_datos):
    app.dependency_overrides[get_settings] = lambda: lake_con_datos
    yield TestClient(app)
    app.dependency_overrides.clear()


def test_health():
    assert TestClient(app).get("/health").json() == {"status": "ok"}


def test_503_sin_gold(settings):
    app.dependency_overrides[get_settings] = lambda: settings
    try:
        assert TestClient(app).get("/kpis/plantas").status_code == 503
    finally:
        app.dependency_overrides.clear()


def test_kpis_plantas(client):
    data = client.get("/kpis/plantas").json()
    assert {d["planta_id"] for d in data} == {"PL01", "PL02", "PL03"}
    peor = max(data, key=lambda d: d["pct_fuera_tolerancia"])
    assert peor["planta_id"] == "PL03"  # la planta con la báscula desajustada


def test_kpis_diarios_filtra(client):
    data = client.get("/kpis/diarios", params={"planta_id": "PL01", "desde": "2026-11-10"}).json()
    assert data and all(d["planta_id"] == "PL01" and d["fecha"] >= "2026-11-10" for d in data)


def test_fuera_tolerancia_ordenado(client):
    data = client.get("/amasadas/fuera-tolerancia", params={"limite": 5}).json()
    desv = [abs(d["desviacion_cemento_pct"]) for d in data]
    assert len(data) == 5 and desv == sorted(desv, reverse=True)


def test_limite_validado(client):
    assert client.get("/amasadas/fuera-tolerancia", params={"limite": 0}).status_code == 422


def test_historial_receta(client):
    assert len(client.get("/recetas/HA-25/historial").json()) == 2
    assert client.get("/recetas/NOEXISTE/historial").status_code == 404
