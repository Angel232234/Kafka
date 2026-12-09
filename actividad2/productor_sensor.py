"""Productor de sensores para la Actividad 2: envía telemetría bruta cada segundo."""

from datetime import datetime
import json
import random
import time
from kafka import KafkaProducer

BOOTSTRAP_SERVERS = ["localhost:9092"]
TOPIC = "telemetria-bruta"
SENSORES = ["S-01", "S-02", "S-03", "S-04"]


def main() -> None:
    """Genera lecturas con sensor_id, temperatura y timestamp hacia telemetria-bruta."""
    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )

    print(f"Productor de sensores iniciado. Enviando a '{TOPIC}'...")
    try:
        while True:
            mensaje = {
                "sensor_id": random.choice(SENSORES),
                "temperatura": round(random.uniform(15.0, 38.0), 1),
                "timestamp": datetime.now().isoformat(timespec="seconds"),
            }
            producer.send(TOPIC, value=mensaje)
            producer.flush()
            print(f"Enviado: {mensaje}")
            time.sleep(1)
    except KeyboardInterrupt:
        print("\nProductor de sensores detenido por el usuario.")
    finally:
        producer.close()


if __name__ == "__main__":
    main()
