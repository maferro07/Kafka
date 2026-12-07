from kafka import KafkaProducer
import json
import random
import time

producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

sensores = ["S-01", "S-02", "S-03", "S-04"]

print("Productor IoT iniciado")

while True:
    mensaje = {
        "sensor_id": random.choice(sensores),
        "temperatura": round(random.uniform(15, 38), 2)
    }

    producer.send("telemetria-iot", value=mensaje)
    producer.flush()

    print("Enviado:", mensaje)

    time.sleep(2)

