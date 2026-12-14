"""Tests de la capa de IA sin llamar a ningún LLM real (requieren el extra [ai])."""

import asyncio
import json

import pytest

pytest.importorskip("langgraph")
pytest.importorskip("mcp")

from langchain_core.messages import AIMessage  # noqa: E402

from amasadas.config import get_settings  # noqa: E402


@pytest.fixture
def gold(lake_con_datos, monkeypatch):
    monkeypatch.setattr("amasadas.kpis.get_settings", lambda: lake_con_datos)
    return lake_con_datos


def test_mcp_expone_tools_y_resource(gold):
    from amasadas.mcp_server import mcp

    async def check():
        tools = {t.name for t in await mcp.list_tools()}
        resources = {str(r.uri) for r in await mcp.list_resources()}
        res = await mcp.call_tool("resumen_plantas", {})
        return tools, resources, json.loads(res.content[0].text)

    tools, resources, data = asyncio.run(check())
    assert {"resumen_plantas", "kpis_diarios", "amasadas_fuera_tolerancia"} <= tools
    assert "amasadas://modelo" in resources
    assert len(data) == 3


class FakeLLM:
    """Primero pide la tool resumen_plantas; cuando recibe su resultado, responde."""

    def bind_tools(self, _tools):
        return self

    def invoke(self, messages):
        if messages[-1].type == "tool":
            peor = max(json.loads(messages[-1].content), key=lambda d: d["pct_fuera_tolerancia"])
            return AIMessage(f"La peor planta es {peor['planta_id']}")
        return AIMessage("", tool_calls=[{"name": "resumen_plantas", "args": {}, "id": "c1"}])


def test_agente_usa_la_tool_y_responde(gold, monkeypatch):
    from amasadas import agent

    monkeypatch.setattr(agent, "_llm", lambda: FakeLLM())
    assert agent.ask("¿Qué planta dosifica peor?") == "La peor planta es PL03"
    get_settings.cache_clear()
