from pathlib import Path

import pytest

from amasadas.config import Settings, get_settings


@pytest.fixture
def settings(tmp_path: Path) -> Settings:
    return Settings(lake_path=tmp_path / "lake")


@pytest.fixture
def lake_con_datos(settings: Settings) -> Settings:
    """Lago completo (bronze -> gold) con 1.500 amasadas sintéticas."""
    from amasadas.pipeline import run
    from amasadas.streaming import seed_bronze

    seed_bronze(1500, settings=settings)
    run(settings)
    return settings


@pytest.fixture(autouse=True)
def _limpia_cache_settings():
    get_settings.cache_clear()
    yield
    get_settings.cache_clear()
