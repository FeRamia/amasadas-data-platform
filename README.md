# amasadas-data-platform

Producto de datos end-to-end sobre amasadas de planta de hormigón: del sensor al agente de IA.

```
PLC (simulado) ──MQTT──► puente ──Kafka──► consumidor ──► BRONZE ──► SILVER ──► GOLD ──► API FastAPI
                                 (idempotente)  (commit manual)  (Delta)  (validado) (estrella)  ├─► servidor MCP
                                                                                                 └─► agente LangGraph
```

| Capa | Qué hace | Dónde |
| --- | --- | --- |
| Ingesta | PLC → MQTT (QoS 1) → puente → Kafka (clave `amasada_id`, productor idempotente) | `src/amasadas/streaming.py` |
| Bronze | Mensaje crudo + linaje (`topic`, `partition`, `offset`), MERGE idempotente | `streaming.py`, `pipeline.py` |
| Silver | Validación con Pydantic, cuarentena, deduplicado, columnas derivadas | `pipeline.py` |
| Gold | Estrella: `fact_amasada`, `dim_receta` (SCD2), `dim_fecha`, `dim_planta`; `kpi_planta_dia` | `pipeline.py` |
| Servicio | API REST de KPIs (FastAPI + Pydantic), OpenAPI en `/docs` | `api.py` |
| IA | Servidor MCP (tools + resource) y agente LangGraph con tools | `mcp_server.py`, `agent.py` |
| Cloud | Mismo modelo en Databricks (Delta, Auto Loader, MERGE) y Snowflake | `databricks/`, `snowflake/` |

Los datos son sintéticos (`generator.py`) y traen "suciedad" a propósito: duplicados, lecturas
imposibles y un sensor caído. La planta **PL03** tiene la báscula de cemento desajustada y la receta
**HA-25** cambia de dosificación a mitad de mes (300 → 310 kg/m³), lo que genera una segunda versión en
`dim_receta`.

## Arranque rápido (sin Docker, 2 minutos)

```bash
python -m venv .venv
.venv\Scripts\activate            # Linux/Mac: source .venv/bin/activate
pip install -e ".[dev,ai]"
amasadas seed -n 5000             # escribe 5.000 amasadas en bronze
amasadas pipeline                 # bronze -> silver -> gold
amasadas kpis                     # resumen por planta
amasadas api                      # http://localhost:8000/docs
pytest                            # 23 tests
```

> Si estás detrás de un proxy corporativo que intercepta SSL: `pip install --upgrade pip`
> (las versiones recientes usan el almacén de certificados del sistema).

## Flujo de streaming completo (con Docker)

```bash
pip install -e ".[streaming]"
docker compose up -d              # Mosquitto :1883, Kafka :9092, Kafka UI :8080
amasadas bridge                   # terminal 1: MQTT -> Kafka
amasadas simulate-plc -n 2000     # terminal 2: el "PLC" publica amasadas
amasadas consume                  # terminal 3: Kafka -> bronze (para tras 15 s sin mensajes)
amasadas pipeline
```

En http://localhost:8080 verás el topic `amasadas.raw` con 3 particiones, los offsets y el consumer
group `bronze-writer`. Para demostrar el **reprocesado**, reinicia los offsets y vuelve a consumir;
bronze no se duplica gracias al MERGE por `(topic, partition, offset)`:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:19092 \
  --group bronze-writer --reset-offsets --to-earliest --topic amasadas.raw --execute
amasadas consume
```

Resultado esperado: vuelve a leer todos los mensajes y bronze mantiene el mismo número de filas.
(En Git Bash antepón `MSYS_NO_PATHCONV=1` al `docker compose exec`; en PowerShell no hace falta.)

## IA: servidor MCP y agente

```bash
amasadas mcp                      # servidor MCP por stdio
npx @modelcontextprotocol/inspector .venv/Scripts/amasadas mcp   # probarlo con el Inspector
```

Para usarlo desde VS Code, Cursor u otro cliente MCP, añade al fichero de configuración MCP:

```json
{ "mcpServers": { "amasadas": { "command": "<ruta>/.venv/Scripts/amasadas.exe", "args": ["mcp"],
  "env": { "AMASADAS_LAKE_PATH": "<ruta>/data/lake" } } } }
```

Agente (necesita un modelo; por defecto Azure OpenAI, configúralo en `.env` a partir de `.env.example`):

```bash
amasadas ask "¿Qué planta dosifica peor el cemento y desde cuándo cambió la receta HA-25?"
```

## Databricks (Free Edition)

1. `amasadas export -o data/amasadas.jsonl`
2. Crea una cuenta en Databricks Free Edition. En *Catalog* crea el volume
   `workspace.amasadas.raw` (o ejecuta la primera celda de `01_bronze.py`) y sube el fichero a
   `/Volumes/workspace/amasadas/raw/landing/`.
3. Importa `databricks/01_bronze.py`, `02_silver.py` y `03_gold.sql` (*Workspace > Import*) y
   ejecútalos en orden. Opcional: encadénalos en un *Job* con tres tareas.

## Snowflake

Abre una cuenta de prueba, sube `data/amasadas.jsonl` al stage y ejecuta `snowflake/amasadas.sql`.

## Equivalencia en Azure

| Local | Azure |
| --- | --- |
| Kafka | Event Hubs (endpoint compatible con Kafka: solo cambia `bootstrap.servers` y SASL) |
| `data/lake` | ADLS Gen2 |
| CLI `pipeline` | Databricks Workflows o Data Factory |
| API | Container Apps / App Service |
| LLM | Azure OpenAI |
| `.env` | Key Vault |

## Decisiones de diseño

- **Funciones puras** en el pipeline (`DataFrame -> DataFrame`): se testean sin disco ni cluster.
- **Idempotencia en todas las capas**: MERGE por clave natural; reejecutar no duplica (hay test).
- **Cuarentena** en vez de descartar: los rechazos se auditan y se pueden reprocesar.
- **Una sola capa de consulta** (`kpis.py`) que usan la API, el MCP y el agente.
- Local con Polars + delta-rs para iterar rápido; en Databricks el mismo modelo con Spark.
