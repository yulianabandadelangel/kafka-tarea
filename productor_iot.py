# Actividad 1 - Productor IoT
# Manda cada 2 segundos un mensaje con solo el sensor y la temperatura.
from kafka import KafkaProducer
import json, random, time

producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8'))

sensores = ["S-01", "S-02", "S-03", "S-04"]
print("Productor IoT iniciado...")

while True:
    mensaje = {
        "sensor_id": random.choice(sensores),
        "temperatura": round(random.uniform(15, 38), 1)
    }
    producer.send('telemetria-iot', value=mensaje)
    print("Enviado:", mensaje)
    time.sleep(2)
