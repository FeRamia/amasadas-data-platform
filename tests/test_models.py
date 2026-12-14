import pytest
from pydantic import ValidationError

from amasadas.generator import generar_amasadas
from amasadas.models import AmasadaEvent


def evento_valido() -> dict:
    return next(generar_amasadas(1, dirty=False))


def test_evento_generado_es_valido():
    ev = AmasadaEvent.model_validate(evento_valido())
    assert ev.volumen_m3 > 0


@pytest.mark.parametrize(
    ("campo", "valor"),
    [("cemento_kg_real", -1.0), ("volumen_m3", 0), ("temperatura_c", 99), ("amasada_id", "")],
)
def test_rechaza_valores_imposibles(campo, valor):
    ev = evento_valido() | {campo: valor}
    with pytest.raises(ValidationError):
        AmasadaEvent.model_validate(ev)


def test_rechaza_fin_anterior_a_inicio():
    ev = evento_valido()
    ev["ts_fin"] = ev["ts_inicio"]
    with pytest.raises(ValidationError, match="posterior"):
        AmasadaEvent.model_validate(ev)
