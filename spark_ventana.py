from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    from_json, col, to_timestamp, window, avg, round
)
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType
)

spark = SparkSession.builder \
    .appName("PromedioTemperaturas") \
    .master("local[2]") \
    .config("spark.sql.shuffle.partitions", "2") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

esquema = StructType([
    StructField("sensor_id", StringType()),
    StructField("temperatura", DoubleType()),
    StructField("timestamp", StringType())
])

datos = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "alertas-criticas") \
    .option("startingOffsets", "earliest") \
    .load()

alertas = datos.selectExpr("CAST(value AS STRING)") \
    .select(from_json(col("value"), esquema).alias("dato")) \
    .select("dato.*")

alertas = alertas.withColumn(
    "timestamp",
    to_timestamp(col("timestamp"))
)

promedios = alertas \
    .withWatermark("timestamp", "30 seconds") \
    .groupBy(
        window(col("timestamp"), "30 seconds", "10 seconds"),
        col("sensor_id")
    ) \
    .agg(
        round(avg("temperatura"), 2).alias("temp_media")
    )

consulta = promedios.writeStream \
    .outputMode("update") \
    .format("console") \
    .trigger(processingTime="10 seconds") \
    .option("truncate", "false") \
    .start()

consulta.awaitTermination()
