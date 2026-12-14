"""Agente LangGraph mínimo que responde preguntas de negocio usando los KPIs como tools.

El grafo se construye a mano (en vez de un agente prefabricado) para poder explicarlo:

    START -> llm --(¿pide tool?)--> tools -> llm -> ... -> END
"""

import json

from langchain_core.messages import HumanMessage, SystemMessage
from langchain_core.tools import tool
from langgraph.graph import END, START, MessagesState, StateGraph
from langgraph.prebuilt import ToolNode, tools_condition

from amasadas import kpis
from amasadas.config import get_settings

SYSTEM = (
    "Eres un analista de producción de plantas de hormigón. Responde en español, con cifras "
    "concretas y siempre basándote en las herramientas. Si un dato no está, dilo."
)


@tool
def resumen_plantas() -> str:
    """KPIs agregados por planta en todo el periodo."""
    return json.dumps(kpis.resumen_plantas(), default=str)


@tool
def amasadas_fuera_tolerancia(planta_id: str | None = None, limite: int = 10) -> str:
    """Peores amasadas por desviación de cemento. planta_id opcional (PL01, PL02, PL03)."""
    rows = kpis.amasadas_fuera_tolerancia(planta_id, limite)
    return json.dumps([r.model_dump(mode="json") for r in rows])


@tool
def historial_receta(receta_id: str) -> str:
    """Versiones de dosificación de una receta (SCD2), p. ej. HA-25."""
    return json.dumps(kpis.historial_receta(receta_id), default=str)


TOOLS = [resumen_plantas, amasadas_fuera_tolerancia, historial_receta]


def _llm():  # type: ignore[no-untyped-def]
    model = get_settings().llm_model
    if model.startswith("azure_openai:"):
        from langchain_openai import AzureChatOpenAI

        return AzureChatOpenAI(azure_deployment=model.split(":", 1)[1], temperature=0)
    from langchain.chat_models import init_chat_model

    return init_chat_model(model, temperature=0)


def build_graph():  # type: ignore[no-untyped-def]
    llm = _llm().bind_tools(TOOLS)

    def call_llm(state: MessagesState) -> dict[str, list]:
        return {"messages": [llm.invoke([SystemMessage(SYSTEM), *state["messages"]])]}

    g = StateGraph(MessagesState)
    g.add_node("llm", call_llm)
    g.add_node("tools", ToolNode(TOOLS))
    g.add_edge(START, "llm")
    g.add_conditional_edges("llm", tools_condition, {"tools": "tools", END: END})
    g.add_edge("tools", "llm")
    return g.compile()


def ask(pregunta: str) -> str:
    result = build_graph().invoke({"messages": [HumanMessage(pregunta)]})
    return str(result["messages"][-1].content)
