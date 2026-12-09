"""Consumidor MongoDB para la Actividad 2: persiste alertas críticas en MongoDB."""

import json
import time
from kafka import KafkaConsumer
from pymongo import MongoClient

BOOTSTRAP_SERVERS = ["localhost:9092"]
TOPIC = "alertas-criticas"
MONGO_URI = "mongodb://localhost:27017/"
DB_NAME = "invernadero_db"
COLLECTION_NAME = "alertas_temperatura"


def crear_consumidor() -> KafkaConsumer:
    """Crea una instancia de KafkaConsumer suscrita a alertas-criticas."""
    return KafkaConsumer(
        TOPIC,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        group_id="grupo-alertas-mongodb",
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
    """Lee mensajes del topic alertas-criticas y los guarda en MongoDB."""
    mongo_client = MongoClient(MONGO_URI)
    coleccion = mongo_client[DB_NAME][COLLECTION_NAME]
    consumer = None

    print(
        f"Consumidor MongoDB escuchando '{TOPIC}' -> '{DB_NAME}.{COLLECTION_NAME}'..."
    )
    try:
        while True:
            try:
                consumer = crear_consumidor()
                for mensaje in consumer:
                    datos = mensaje.value
                    coleccion.insert_one(datos.copy())
                    print(f"Alerta guardada en MongoDB: {datos}")
            except ValueError as err:
                if "Invalid file descriptor" not in str(err):
                    raise
                print("Reconectando consumidor tras cierre de socket en Windows...")
                cerrar_consumidor(consumer)
                consumer = None
                time.sleep(1)
    except KeyboardInterrupt:
        print("\nConsumidor MongoDB detenido por el usuario.")
    finally:
        cerrar_consumidor(consumer)
        mongo_client.close()


if __name__ == "__main__":
    main()
