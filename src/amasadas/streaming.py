"""Streaming: PLC simulado -> MQTT -> puente -> Kafka -> consumidor -> bronze (Delta).

Garantías:
- Productor Kafka idempotente (enable.idempotence + acks=all): un reintento no duplica en el log.
- Clave del mensaje = amasada_id: todas las versiones de una amasada caen en la misma partición
  y se mantiene su orden.
- Consumidor con commit manual DESPUÉS de escribir en bronze (at-least-once) y escritura con MERGE
  por (topic, partition, offset): si se reprocesa un lote, no se duplica -> exactly-once efectivo.
- Mensajes que no se pueden parsear van a un topic DLQ en vez de parar el consumo.
"""

import json
import logging
import time
from typing import Any

from amasadas import lake
from amasadas.config import Settings, get_settings
from amasadas.generator import generar_amasadas
from amasadas.pipeline import BRONZE_KEYS, to_bronze

log = logging.getLogger("amasadas.streaming")


def simulate_plc(n: int, rate_per_s: float, settings: Settings | None = None) -> None:
    """Publica amasadas en MQTT como haría el PLC de cada planta (QoS 1)."""
    import paho.mqtt.client as mqtt

    s = settings or get_settings()
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="plc-simulator")
    client.connect(s.mqtt_host, s.mqtt_port)
    client.loop_start()
    for ev in generar_amasadas(n):
        topic = s.mqtt_topic.replace("+", ev["planta_id"])
        client.publish(topic, json.dumps(ev), qos=1).wait_for_publish()
        time.sleep(1 / rate_per_s)
    client.loop_stop()
    client.disconnect()
    log.info("Publicadas %s amasadas en MQTT", n)


def _kafka_producer(s: Settings) -> Any:
    from confluent_kafka import Producer

    return Producer(
        {
            "bootstrap.servers": s.kafka_bootstrap,
            "enable.idempotence": True,  # implica acks=all y reintentos sin duplicados
            "acks": "all",
            "linger.ms": 20,
            "compression.type": "lz4",
        }
    )


def bridge_mqtt_to_kafka(settings: Settings | None = None) -> None:
    """Se suscribe a MQTT y reenvía cada mensaje a Kafka con clave amasada_id."""
    import paho.mqtt.client as mqtt

    s = settings or get_settings()
    producer = _kafka_producer(s)

    def on_delivery(err: Any, msg: Any) -> None:
        if err:
            log.error("Fallo al entregar en Kafka: %s", err)

    def on_message(_c: Any, _u: Any, msg: Any) -> None:
        try:
            key = json.loads(msg.payload)["amasada_id"]
            producer.produce(s.kafka_topic, key=key, value=msg.payload, on_delivery=on_delivery)
        except (ValueError, KeyError):
            producer.produce(s.kafka_dlq_topic, value=msg.payload)
        producer.poll(0)

    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="mqtt-kafka-bridge")
    client.on_message = on_message
    client.connect(s.mqtt_host, s.mqtt_port)
    client.subscribe(s.mqtt_topic, qos=1)
    log.info("Puente activo: MQTT %s -> Kafka %s", s.mqtt_topic, s.kafka_topic)
    try:
        client.loop_forever()
    finally:
        producer.flush(10)


def consume_to_bronze(
    batch_size: int = 500, idle_timeout_s: float = 15.0, settings: Settings | None = None
) -> int:
    """Lee de Kafka en lotes y escribe en bronze. Termina tras idle_timeout_s sin mensajes."""
    from confluent_kafka import Consumer

    s = settings or get_settings()
    consumer = Consumer(
        {
            "bootstrap.servers": s.kafka_bootstrap,
            "group.id": s.kafka_group,
            "enable.auto.commit": False,  # commit manual tras persistir
            "auto.offset.reset": "earliest",
            "isolation.level": "read_committed",
        }
    )
    consumer.subscribe([s.kafka_topic])
    total, last_msg = 0, time.monotonic()
    try:
        while time.monotonic() - last_msg < idle_timeout_s:
            msgs = consumer.consume(num_messages=batch_size, timeout=1.0)
            msgs = [m for m in msgs if m.error() is None]
            if not msgs:
                continue
            last_msg = time.monotonic()
            # Agrupamos por partición para conservar (topic, partition, offset) como clave.
            por_particion: dict[int, list[Any]] = {}
            for m in msgs:
                por_particion.setdefault(m.partition(), []).append(m)
            for partition, ms in por_particion.items():
                eventos = [json.loads(m.value()) for m in ms]
                df = to_bronze(eventos, s.kafka_topic, partition, [m.offset() for m in ms])
                lake.merge(df, s.table("bronze", "amasadas"), keys=BRONZE_KEYS, update=False)
            consumer.commit(asynchronous=False)
            total += len(msgs)
            log.info("Lote de %s mensajes escrito en bronze (total %s)", len(msgs), total)
    finally:
        consumer.close()
    return total


def seed_bronze(n: int, settings: Settings | None = None) -> int:
    """Atajo sin Docker: escribe amasadas sintéticas directamente en bronze."""
    s = settings or get_settings()
    eventos = list(generar_amasadas(n))
    df = to_bronze(eventos, "seed", 0, list(range(len(eventos))))
    lake.merge(df, s.table("bronze", "amasadas"), keys=BRONZE_KEYS, update=False)
    return len(eventos)
