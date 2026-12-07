from kafka import KafkaConsumer
from pymongo import MongoClient
import json

cliente = MongoClient("mongodb://localhost:27017/")

db = cliente["kafka_iot"]
coleccion = db["alertas_temperatura"]

consumer = KafkaConsumer(
    "alertas-criticas",
    bootstrap_servers=["localhost:9092"],
    group_id="grupo-alertas-mongodb",
    auto_offset_reset="earliest",
    value_deserializer=lambda m: json.loads(m.decode("utf-8"))
)

print("Consumidor MongoDB iniciado")

for mensaje in consumer:
    dato = mensaje.value

    coleccion.insert_one(dato)

    print("Alerta guardada:", dato)
