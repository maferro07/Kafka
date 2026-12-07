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

## Actividad 2: Pipeline de Dos Topics

- productor_sensor.py: genera datos de sensores.
- filtro_alertas.py: filtra temperaturas superiores a 30 °C.
- consumidor_mongodb.py: almacena las alertas en MongoDB.

## Actividad 3: Spark Structured Streaming

- spark_conteo.py: contabiliza las alertas por sensor
  y actualiza los resultados cada 5 segundos.
- spark_ventana.py: calcula la temperatura promedio
  por sensor en ventanas de 30 segundos con
  desplazamientos de 10 segundos.
