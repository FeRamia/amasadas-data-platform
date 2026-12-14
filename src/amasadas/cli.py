"""CLI: `amasadas <comando>`. Ejecuta `amasadas -h` para ver los comandos."""

import argparse
import json
import logging


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    p = argparse.ArgumentParser(prog="amasadas")
    sub = p.add_subparsers(dest="cmd", required=True)

    seed = sub.add_parser(
        "seed", help="Genera amasadas sintéticas directamente en bronze (sin Docker)"
    )
    seed.add_argument("-n", type=int, default=5000)

    exp = sub.add_parser("export", help="Exporta amasadas a JSON Lines (para subir a Databricks)")
    exp.add_argument("-n", type=int, default=5000)
    exp.add_argument("-o", "--output", default="data/amasadas.jsonl")

    plc = sub.add_parser("simulate-plc", help="Publica amasadas en MQTT como el PLC")
    plc.add_argument("-n", type=int, default=2000)
    plc.add_argument("--rate", type=float, default=50, help="Mensajes por segundo")

    sub.add_parser("bridge", help="Puente MQTT -> Kafka (bloqueante)")

    consume = sub.add_parser("consume", help="Kafka -> bronze (para tras N s sin mensajes)")
    consume.add_argument("--idle", type=float, default=15)

    sub.add_parser("pipeline", help="bronze -> silver -> gold")
    sub.add_parser("kpis", help="Muestra el resumen de KPIs por planta")

    api = sub.add_parser("api", help="Arranca la API FastAPI")
    api.add_argument("--port", type=int, default=8000)

    mcp = sub.add_parser("mcp", help="Arranca el servidor MCP")
    mcp.add_argument("--transport", default="stdio", choices=["stdio", "streamable-http"])

    agent = sub.add_parser("ask", help="Pregunta al agente LangGraph")
    agent.add_argument("pregunta")

    a = p.parse_args()
    match a.cmd:
        case "seed":
            from amasadas.streaming import seed_bronze

            print(f"{seed_bronze(a.n)} amasadas escritas en bronze")
        case "export":
            from pathlib import Path

            from amasadas.generator import generar_amasadas

            out = Path(a.output)
            out.parent.mkdir(parents=True, exist_ok=True)
            with out.open("w", encoding="utf-8") as f:
                for ev in generar_amasadas(a.n):
                    f.write(json.dumps(ev) + "\n")
            print(f"Escrito {out}")
        case "simulate-plc":
            from amasadas.streaming import simulate_plc

            simulate_plc(a.n, a.rate)
        case "bridge":
            from amasadas.streaming import bridge_mqtt_to_kafka

            bridge_mqtt_to_kafka()
        case "consume":
            from amasadas.streaming import consume_to_bronze

            print(f"{consume_to_bronze(idle_timeout_s=a.idle)} mensajes consumidos")
        case "pipeline":
            from amasadas.pipeline import run

            print(json.dumps(run(), indent=2))
        case "kpis":
            from amasadas.kpis import resumen_plantas

            print(json.dumps(resumen_plantas(), indent=2))
        case "api":
            import uvicorn

            uvicorn.run("amasadas.api:app", port=a.port, reload=False)
        case "mcp":
            from amasadas.mcp_server import main as mcp_main

            mcp_main(a.transport)
        case "ask":
            from amasadas.agent import ask

            print(ask(a.pregunta))


if __name__ == "__main__":
    main()
