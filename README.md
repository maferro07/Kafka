# Apache Kafka

## Actividad 1: Enriquecimiento de Datos en Vuelo

El objetivo de esta actividad es simular la transmisión
de datos de sensores IoT mediante Apache Kafka,
enriquecer la información y almacenarla en MongoDB.

## Archivos

- productor_iot.py: genera temperaturas aleatorias
  de cuatro sensores cada dos segundos.
- consumidor_iot.py: recibe los datos, agrega la
  ubicación, responsable y fecha de recepción,
  y almacena los documentos en MongoDB.
- docker-compose.yml: configura los servicios
  de Kafka y MongoDB.

## Tecnologías utilizadas

- Apache Kafka
- MongoDB
- Python
- Docker
- Ubuntu
