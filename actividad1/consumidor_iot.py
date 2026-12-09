"""Consumidor IoT para la Actividad 1: enriquece las lecturas y las guarda en MongoDB."""

from datetime import datetime
import json
from kafka import KafkaConsumer
from pymongo import MongoClient

BOOTSTRAP_SERVERS = ["localhost:9092"]
TOPIC = "telemetria-iot"
MONGO_URI = "mongodb://localhost:27017/"
DB_NAME = "invernadero_db"
COLLECTION_NAME = "telemetria_enriquecida"

SENSORES_INFO = {
    "S-01": {"ubicacion": "Invernadero Norte", "responsable": "Ana"},
    "S-02": {"ubicacion": "Invernadero Sur", "responsable": "Pedro"},
    "S-03": {"ubicacion": "Almacén Semillas", "responsable": "Laura"},
    "S-04": {"ubicacion": "Zona de Cuarentena", "responsable": "Marc"},
}


def main() -> None:
    """Consume mensajes IoT, añade metadatos del sensor y persiste en MongoDB."""
    mongo_client = MongoClient(MONGO_URI)
    coleccion = mongo_client[DB_NAME][COLLECTION_NAME]

    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        group_id="grupo-iot-enriquecimiento",
        auto_offset_reset="earliest",
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
    )

    print(
        f"Consumidor IoT escuchando '{TOPIC}' -> MongoDB '{DB_NAME}.{COLLECTION_NAME}'..."
    )
    try:
        for mensaje in consumer:
            datos = mensaje.value
            sensor_id = datos.get("sensor_id")
            info = SENSORES_INFO.get(
                sensor_id, {"ubicacion": "Desconocida", "responsable": "Sin asignar"}
            )

            documento = {
                "sensor_id": sensor_id,
                "temperatura": datos.get("temperatura"),
                "ubicacion": info["ubicacion"],
                "responsable": info["responsable"],
                "timestamp": datetime.now().isoformat(timespec="seconds"),
            }
            coleccion.insert_one(documento.copy())
            print(f"Guardado en MongoDB: {documento}")
    except KeyboardInterrupt:
        print("\nConsumidor IoT detenido por el usuario.")
    finally:
        consumer.close()
        mongo_client.close()


if __name__ == "__main__":
    main()
