from kafka import KafkaConsumer
from pymongo import MongoClient
from datetime import datetime
import json

cliente = MongoClient("mongodb://localhost:27017/")
db = cliente["kafka_iot"]
coleccion = db["telemetria_enriquecida"]

sensores_info = {
    "S-01": {
        "ubicacion": "Invernadero Norte",
        "responsable": "Ana"
    },
    "S-02": {
        "ubicacion": "Invernadero Sur",
        "responsable": "Pedro"
    },
    "S-03": {
        "ubicacion": "Almacén Semillas",
        "responsable": "Laura"
    },
    "S-04": {
        "ubicacion": "Zona de Cuarentena",
        "responsable": "Marc"
    }
}

consumer = KafkaConsumer(
    "telemetria-iot",
    bootstrap_servers=["localhost:9092"],
    group_id="grupo-iot",
    auto_offset_reset="earliest",
    value_deserializer=lambda m: json.loads(m.decode("utf-8"))
)

print("Consumidor IoT iniciado")

for mensaje in consumer:
    dato = mensaje.value
    sensor_id = dato["sensor_id"]

    documento = {
        "sensor_id": sensor_id,
        "temperatura": dato["temperatura"],
        "ubicacion": sensores_info[sensor_id]["ubicacion"],
        "responsable": sensores_info[sensor_id]["responsable"],
        "timestamp": datetime.now().isoformat()
    }

    coleccion.insert_one(documento)

    print("Guardado:", documento)
