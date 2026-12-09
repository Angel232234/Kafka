"""Productor IoT para la Actividad 1: emite lecturas de temperatura cada 2 segundos."""

import json
import random
import time
from kafka import KafkaProducer

BOOTSTRAP_SERVERS = ["localhost:9092"]
TOPIC = "telemetria-iot"
SENSORES = ["S-01", "S-02", "S-03", "S-04"]


def main() -> None:
    """Genera y envía lecturas aleatorias de sensores IoT al topic de Kafka."""
    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )

    print(f"Productor IoT iniciado. Enviando mensajes al topic '{TOPIC}'...")
    try:
        while True:
            mensaje = {
                "sensor_id": random.choice(SENSORES),
                "temperatura": round(random.uniform(15.0, 38.0), 1),
            }
            producer.send(TOPIC, value=mensaje)
            producer.flush()
            print(f"Enviado: {mensaje}")
            time.sleep(2)
    except KeyboardInterrupt:
        print("\nProductor IoT detenido por el usuario.")
    finally:
        producer.close()


if __name__ == "__main__":
    main()
