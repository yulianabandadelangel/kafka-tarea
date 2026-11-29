# Actividad 3 - Script B
# Temperatura media por sensor en ventanas de 30 segundos que avanzan cada 10 segundos.
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, to_timestamp, window, avg, round as redondear
from pyspark.sql.types import StructType, StringType, DoubleType

spark = SparkSession.builder.appName("VentanaTemperatura").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

esquema = StructType() \
    .add("sensor_id", StringType()) \
    .add("temperatura", DoubleType()) \
    .add("timestamp", StringType())

df = spark.readStream.format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "alertas-criticas") \
    .option("startingOffsets", "earliest") \
    .load()

datos = df.selectExpr("CAST(value AS STRING) AS json") \
    .select(from_json(col("json"), esquema).alias("d")).select("d.*") \
    .withColumn("tiempo", to_timestamp(col("timestamp")))

resultado = datos \
    .withWatermark("tiempo", "30 seconds") \
    .groupBy(window(col("tiempo"), "30 seconds", "10 seconds"), col("sensor_id")) \
    .agg(redondear(avg("temperatura"), 2).alias("temp_media"))

consulta = resultado.writeStream \
    .outputMode("update") \
    .format("console") \
    .option("truncate", "false") \
    .start()

consulta.awaitTermination()
