from kafka import KafkaProducer
from datetime import datetime
import json
import random
import time

producer = KafkaProducer(
    bootstrap_servers=["localhost:9092"],
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

sensores = ["S-01", "S-02", "S-03", "S-04"]

print("Productor de sensores iniciado")

while True:
    mensaje = {
        "sensor_id": random.choice(sensores),
        "temperatura": round(random.uniform(15, 38), 2),
        "timestamp": datetime.now().isoformat()
    }

    producer.send("telemetria-bruta", value=mensaje)
    producer.flush()

    print("Enviado:", mensaje)

    time.sleep(1)
