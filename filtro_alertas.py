# Actividad 2 - Filtro de alertas
# Lee de telemetria-bruta. Si la temperatura es mayor a 30 la manda a alertas-criticas.
# Si no, la ignora.
from kafka import KafkaConsumer, KafkaProducer
import json

consumer = KafkaConsumer(
    'telemetria-bruta',
    bootstrap_servers=['localhost:9092'],
    group_id='grupo-filtro',
    auto_offset_reset='earliest',
    value_deserializer=lambda m: json.loads(m.decode('utf-8')))

producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8'))

print("Filtro de alertas funcionando...")

for msg in consumer:
    dato = msg.value
    if dato["temperatura"] > 30:
        producer.send('alertas-criticas', value=dato)
        print("ALERTA reenviada:", dato)
    else:
        print("Descartado:", dato)
