# Prácticas de Apache Kafka + MongoDB + Spark Structured Streaming

Repositorio con la solución de las 3 actividades prácticas de Apache Kafka en modo KRaft, MongoDB y Apache Spark Structured Streaming.

## Estructura del proyecto

- `docker-compose.yml`: Levanta el broker de Kafka (`kafka-broker-1` en modo KRaft) y una instancia de MongoDB (`mongodb`).
- `requirements.txt`: Dependencias de Python (`kafka-python-ng`, `pymongo`, `pyspark==3.5.0`).

### Actividad 1: Enriquecimiento de Datos en Vuelo
- `actividad1/productor_iot.py`: Emite cada 2 segundos al topic `telemetria-iot` un JSON con `sensor_id` (`S-01` a `S-04`) y `temperatura` aleatoria (15–38 °C).
- `actividad1/consumidor_iot.py`: Lee de `telemetria-iot`, enriquece cada lectura con `ubicacion`, `responsable` y `timestamp` (ISO 8601) y guarda el documento resultante en MongoDB (`invernadero_db.telemetria_enriquecida`).

### Actividad 2: Pipeline de Dos Topics
- `actividad2/productor_sensor.py`: Envía cada segundo al topic `telemetria-bruta` un JSON con `sensor_id`, `temperatura` (15–38 °C) y `timestamp`.
- `actividad2/filtro_alertas.py`: Consume de `telemetria-bruta`, descarta las lecturas normales y re-publica en el topic `alertas-criticas` únicamente las que superan los 30 °C.
- `actividad2/consumidor_mongodb.py`: Consume exclusivamente del topic `alertas-criticas` e inserta los documentos en MongoDB (`invernadero_db.alertas_temperatura`).

### Actividad 3: Análisis con Spark Structured Streaming
- `actividad3/spark_conteo.py`: Lee en streaming del topic `alertas-criticas` y muestra por consola cada 5 segundos el conteo acumulado de alertas por `sensor_id` (`outputMode("complete")`).
- `actividad3/spark_ventana.py`: Lee en streaming del topic `alertas-criticas` y calcula la temperatura media (`temp_media`) por sensor usando ventanas deslizantes de 30 segundos actualizadas cada 10 segundos con `watermark` de 30 segundos sobre el `timestamp` del evento (`outputMode("update")`).

---

## Puesta en marcha

### 1. Levantar Kafka y MongoDB
```bash
docker compose up -d
```

### 2. Instalar dependencias Python
```bash
pip install -r requirements.txt
```

### 3. Crear los topics en Kafka
```bash
docker exec -it kafka-broker-1 kafka-topics --bootstrap-server kafka-broker-1:9092 --create --if-not-exists --topic telemetria-iot
docker exec -it kafka-broker-1 kafka-topics --bootstrap-server kafka-broker-1:9092 --create --if-not-exists --topic telemetria-bruta
docker exec -it kafka-broker-1 kafka-topics --bootstrap-server kafka-broker-1:9092 --create --if-not-exists --topic alertas-criticas
```

---

## Ejecución de cada actividad

### Actividad 1 (2 terminales)
```bash
# Terminal 1
python actividad1/consumidor_iot.py

# Terminal 2
python actividad1/productor_iot.py
```
Comprobar documentos en MongoDB (al menos 10 para la captura):
```bash
docker exec -it mongodb mongosh --eval "db.getSiblingDB('invernadero_db').telemetria_enriquecida.find().limit(15).pretty()"
```

### Actividad 2 (3 terminales)
```bash
# Terminal 1
python actividad2/consumidor_mongodb.py

# Terminal 2
python actividad2/filtro_alertas.py

# Terminal 3
python actividad2/productor_sensor.py
```
Comprobar en MongoDB que solo hay alertas con `temperatura > 30`:
```bash
docker exec -it mongodb mongosh --eval "db.getSiblingDB('invernadero_db').alertas_temperatura.find().limit(15).pretty()"
```

### Actividad 3 (manteniendo `productor_sensor.py` y `filtro_alertas.py` activos)
```bash
# Conteo por sensor (cada 5s)
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 actividad3/spark_conteo.py

# Media en ventana deslizante de 30s cada 10s
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 actividad3/spark_ventana.py
```
*(También pueden lanzarse directamente con `python actividad3/spark_conteo.py` y `python actividad3/spark_ventana.py` si PySpark está instalado en el entorno).*
