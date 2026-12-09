"""Script B (Actividad 3): temperatura media por sensor en ventanas deslizantes."""

from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, col, from_json, round as spark_round, to_timestamp, window
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC = "alertas-criticas"
KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0"


def main() -> None:
    """Calcula la temperatura media por sensor en ventanas de 30s cada 10s."""
    spark = (
        SparkSession.builder.appName("SparkVentanaAlertas")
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
        .withColumn("event_time", to_timestamp(col("timestamp")))
        .filter(col("sensor_id").isNotNull() & col("event_time").isNotNull())
    )

    ventana = (
        df_alertas.withWatermark("event_time", "30 seconds")
        .groupBy(
            window(col("event_time"), "30 seconds", "10 seconds"),
            col("sensor_id"),
        )
        .agg(spark_round(avg("temperatura"), 2).alias("temp_media"))
    )

    query = (
        ventana.writeStream.outputMode("update")
        .format("console")
        .option("truncate", "false")
        .trigger(processingTime="10 seconds")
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
