# Actividades Kafka

Kafka corre en Docker (modo KRaft) y MongoDB en `localhost:27017`.
Instalar: `pip install kafka-python-ng pymongo pyspark`

## Actividad 1 – Enriquecimiento de datos
- `productor_iot.py`: manda cada 2 s el ID del sensor y una temperatura (15–38 °C) al topic `telemetria-iot`.
- `consumidor_iot.py`: lee el topic, agrega ubicación, responsable y hora, y lo guarda en MongoDB (`telemetria_enriquecida`).

## Actividad 2 – Pipeline de dos topics
- `productor_sensor.py`: manda cada segundo sensor, temperatura y hora a `telemetria-bruta`.
- `filtro_alertas.py`: lee `telemetria-bruta` y solo reenvía a `alertas-criticas` lo que pasa de 30 °C.
- `consumidor_mongodb.py`: lee `alertas-criticas` y lo guarda en MongoDB (`alertas_temperatura`).

## Actividad 3 – Spark Structured Streaming
- `spark_conteo.py`: cuenta las alertas de cada sensor y muestra la tabla cada 5 s.
- `spark_ventana.py`: temperatura media por sensor en ventanas de 30 s que avanzan cada 10 s.

Ejecutar Spark con:
`spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 spark_conteo.py`
