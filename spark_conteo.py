# Actividad 3 - Script A
# Cuenta cuántas alertas lleva cada sensor y muestra la tabla cada 5 segundos.
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pyspark.sql.types import StructType, StringType, DoubleType

spark = SparkSession.builder.appName("ConteoAlertas").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# Forma que tiene el JSON
esquema = StructType() \
    .add("sensor_id", StringType()) \
    .add("temperatura", DoubleType()) \
    .add("timestamp", StringType())

# Leer del topic de Kafka
df = spark.readStream.format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "alertas-criticas") \
    .option("startingOffsets", "earliest") \
    .load()

# Pasar el value a texto y luego a columnas
datos = df.selectExpr("CAST(value AS STRING) AS json") \
    .select(from_json(col("json"), esquema).alias("d")).select("d.*")

conteo = datos.groupBy("sensor_id").count()

consulta = conteo.writeStream \
    .outputMode("complete") \
    .format("console") \
    .trigger(processingTime="5 seconds") \
    .start()

consulta.awaitTermination()
