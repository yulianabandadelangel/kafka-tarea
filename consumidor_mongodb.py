# Actividad 2 - Consumidor MongoDB
# Lee SOLO de alertas-criticas y guarda cada alerta en MongoDB.
from kafka import KafkaConsumer
from pymongo import MongoClient
import json

consumer = KafkaConsumer(
    'alertas-criticas',
    bootstrap_servers=['localhost:9092'],
    group_id='grupo-mongo',
    auto_offset_reset='earliest',
    value_deserializer=lambda m: json.loads(m.decode('utf-8')))

cliente = MongoClient("mongodb://localhost:27017/")
coleccion = cliente["kafka_db"]["alertas_temperatura"]

print("Guardando alertas en MongoDB...")

for msg in consumer:
    dato = msg.value
    coleccion.insert_one(dict(dato))
    print("Alerta guardada:", dato)
