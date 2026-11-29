# Actividad 1 - Consumidor IoT
# Lee el mensaje, le agrega ubicacion, responsable y hora, y lo guarda en MongoDB.
from kafka import KafkaConsumer
from pymongo import MongoClient
from datetime import datetime
import json

# Tabla de datos de cada sensor
sensores_info = {
    "S-01": {"ubicacion": "Invernadero Norte", "responsable": "Ana"},
    "S-02": {"ubicacion": "Invernadero Sur", "responsable": "Pedro"},
    "S-03": {"ubicacion": "Almacén Semillas", "responsable": "Laura"},
    "S-04": {"ubicacion": "Zona de Cuarentena", "responsable": "Marc"},
}

consumer = KafkaConsumer(
    'telemetria-iot',
    bootstrap_servers=['localhost:9092'],
    group_id='grupo-iot',
    auto_offset_reset='earliest',
    value_deserializer=lambda m: json.loads(m.decode('utf-8')))

cliente = MongoClient("mongodb://localhost:27017/")
coleccion = cliente["kafka_db"]["telemetria_enriquecida"]

print("Consumidor IoT esperando mensajes...")

for msg in consumer:
    dato = msg.value
    info = sensores_info.get(dato["sensor_id"], {})
    documento = {
        "sensor_id": dato["sensor_id"],
        "temperatura": dato["temperatura"],
        "ubicacion": info.get("ubicacion"),
        "responsable": info.get("responsable"),
        "timestamp": datetime.now().isoformat(timespec="seconds")
    }
    coleccion.insert_one(documento)
    documento.pop("_id", None)
    print("Guardado en MongoDB:", documento)
