"""Servidor MCP: publica los KPIs de planta para cualquier cliente MCP
(VS Code, Cursor, agentes propios).

- tools: acciones que el modelo decide invocar (consultas parametrizadas).
- resources: contexto de solo lectura identificado por URI (aquí, el modelo de datos).
- transporte: stdio por defecto (proceso local); 'streamable-http' para exponerlo en remoto.
"""

import json

from mcp.server.mcpserver import MCPServer

from amasadas import kpis

mcp = MCPServer("amasadas-kpis")


@mcp.tool()
def resumen_plantas() -> str:
    """KPIs por planta: nº amasadas, m3, desviación media de cemento, % fuera de tolerancia."""
    return json.dumps(kpis.resumen_plantas(), default=str)


@mcp.tool()
def kpis_diarios(planta_id: str, desde: str | None = None, hasta: str | None = None) -> str:
    """KPIs diarios de una planta. Fechas en formato YYYY-MM-DD."""
    from datetime import date

    rows = kpis.kpis_por_dia(
        planta_id,
        date.fromisoformat(desde) if desde else None,
        date.fromisoformat(hasta) if hasta else None,
    )
    return json.dumps([r.model_dump(mode="json") for r in rows])


@mcp.tool()
def amasadas_fuera_tolerancia(planta_id: str | None = None, limite: int = 10) -> str:
    """Peores amasadas por desviación de cemento respecto a la consigna."""
    rows = kpis.amasadas_fuera_tolerancia(planta_id, limite)
    return json.dumps([r.model_dump(mode="json") for r in rows])


@mcp.resource("amasadas://modelo")
def modelo_datos() -> str:
    """Descripción del modelo en estrella de la capa gold."""
    return (
        "fact_amasada (grano: 1 fila por amasada) -> dim_fecha(fecha_sk), dim_planta(planta_id), "
        "dim_receta(receta_sk, SCD2 con valid_from/valid_to/is_current). "
        "kpi_planta_dia: agregado diario por planta."
    )


def main(transport: str = "stdio") -> None:
    mcp.run(transport=transport)  # type: ignore[arg-type]


if __name__ == "__main__":
    main()
