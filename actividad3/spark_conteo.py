"""Script A (Actividad 3): conteo en tiempo real de alertas críticas por sensor."""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC = "alertas-criticas"
KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0"


def main() -> None:
    """Lee alertas-criticas desde Kafka y muestra el conteo por sensor cada 5 segundos."""
    spark = (
        SparkSession.builder.appName("SparkConteoAlertas")
        .config("spark.jars.packages", KAFKA_PACKAGE)
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    schema = StructType(
        [
            StructField("sensor_id", StringType(), True),
            StructField("temperatura", DoubleType(), True),
            StructField("timestamp", StringType(), True),
        ]
    )

    df_kafka = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", BOOTSTRAP_SERVERS)
        .option("subscribe", TOPIC)
        .option("startingOffsets", "earliest")
        .load()
    )

    df_alertas = (
        df_kafka.selectExpr("CAST(value AS STRING) AS json_str")
        .select(from_json(col("json_str"), schema).alias("data"))
        .select("data.*")
        .filter(col("sensor_id").isNotNull())
    )

    conteo = df_alertas.groupBy("sensor_id").count()

    query = (
        conteo.writeStream.outputMode("complete")
        .format("console")
        .option("truncate", "false")
        .trigger(processingTime="5 seconds")
        .start()
    )

    try:
        query.awaitTermination()
    except KeyboardInterrupt:
        print("\nStreaming detenido por el usuario.")
        query.stop()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
