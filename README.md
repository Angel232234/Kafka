# Práctica Apache Kafka, MongoDB y Spark Structured Streaming

## Actividad 1: Enriquecimiento de datos IoT
- **productor_iot.py**: Genera lecturas aleatorias de temperatura (15 °C a 38 °C) para los sensores S-01 a S-04 y las envía al tópico 	elemetria-iot.
- **consumidor_iot.py**: Consume los mensajes, los enriquece con ubicación, responsable y marca de tiempo, y los guarda en MongoDB (invernadero.telemetria_enriquecida).

## Actividad 2: Pipeline de alertas con dos tópicos
- **productor_sensor.py**: Publica lecturas de temperatura en el tópico 	elemetria-bruta.
- **filtro_alertas.py**: Filtra las lecturas mayores a 30 °C y las reenvía al tópico lertas-criticas.
- **consumidor_mongodb.py**: Lee las alertas críticas y las almacena en MongoDB (invernadero.alertas_temperatura).

## Actividad 3: Análisis con Spark Structured Streaming
- **spark_conteo.py**: Calcula en tiempo real el conteo acumulado de alertas críticas por sensor cada 5 segundos.
- **spark_ventana.py**: Calcula la temperatura media por sensor en ventanas deslizantes de 30 segundos actualizadas cada 10 segundos.
