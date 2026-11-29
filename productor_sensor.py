# Actividad 2 - Productor de sensores
# Manda cada segundo: sensor, temperatura y hora al topic telemetria-bruta.
from kafka import KafkaProducer
from datetime import datetime
import json, random, time

producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8'))

sensores = ["S-01", "S-02", "S-03", "S-04"]
print("Productor de sensores iniciado...")

while True:
    mensaje = {
        "sensor_id": random.choice(sensores),
        "temperatura": round(random.uniform(15, 38), 1),
        "timestamp": datetime.now().isoformat(timespec="seconds")
    }
    producer.send('telemetria-bruta', value=mensaje)
    print("Enviado:", mensaje)
    time.sleep(1)
