"""Filtro de alertas para la Actividad 2: consume telemetría bruta y filtra > 30°C."""

import json
import time
from kafka import KafkaConsumer, KafkaProducer

BOOTSTRAP_SERVERS = ["localhost:9092"]
TOPIC_ENTRADA = "telemetria-bruta"
TOPIC_SALIDA = "alertas-criticas"
UMBRAL_TEMPERATURA = 30.0


def crear_consumidor() -> KafkaConsumer:
    """Crea una instancia de KafkaConsumer suscrita al topic de entrada."""
    return KafkaConsumer(
        TOPIC_ENTRADA,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        group_id="grupo-filtro-alertas",
        auto_offset_reset="earliest",
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
    )


def cerrar_consumidor(consumer: KafkaConsumer | None) -> None:
    """Cierra el consumidor ignorando errores de descriptor ya cerrado en Windows."""
    if consumer is None:
        return
    try:
        consumer.close()
    except (ValueError, OSError):
        pass


def main() -> None:
    """Lee de telemetria-bruta y re-publica en alertas-criticas si temperatura > 30."""
    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )
    consumer = None

    print(
        f"Filtro de alertas activo: '{TOPIC_ENTRADA}' -> '{TOPIC_SALIDA}' (temp > {UMBRAL_TEMPERATURA}°C)..."
    )
    try:
        while True:
            try:
                consumer = crear_consumidor()
                for mensaje in consumer:
                    datos = mensaje.value
                    temperatura = datos.get("temperatura")
                    if temperatura is not None and temperatura > UMBRAL_TEMPERATURA:
                        producer.send(TOPIC_SALIDA, value=datos)
                        producer.flush()
                        print(f"[ALERTA] Reenviado a '{TOPIC_SALIDA}': {datos}")
                    else:
                        print(f"[OK] Descartado (<= {UMBRAL_TEMPERATURA}°C): {datos}")
            except ValueError as err:
                if "Invalid file descriptor" not in str(err):
                    raise
                print("Reconectando consumidor tras cierre de socket en Windows...")
                cerrar_consumidor(consumer)
                consumer = None
                time.sleep(1)
    except KeyboardInterrupt:
        print("\nFiltro de alertas detenido por el usuario.")
    finally:
        cerrar_consumidor(consumer)
        producer.close()


if __name__ == "__main__":
    main()
