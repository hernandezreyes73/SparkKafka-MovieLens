# SparkKafka-MovieLens (Versión actualizada)

Repositorio preparado para subir a GitHub. Incluye scripts actualizados para:
- Procesamiento batch (batch_processing.py)
- Análisis exploratorio (eda_spark.py)
- Procesamiento en tiempo real con Kafka (streaming_kafka.py)

## Estructura
- data/ml-1m/: Coloca aquí el dataset MovieLens 1M (descomprimido)
- output/: Salida generada por los scripts
- checkpoints/: Checkpoints para streaming

## Requisitos
- Java 11/17
- Python 3.8+
- Apache Spark 3.3+
- Apache Kafka (zookeeper + kafka broker)

Instalación de dependencias:
```
pip install -r requirements.txt
```

## Ejecutar batch
```
spark-submit batch_processing.py
```

## Ejecutar EDA
```
spark-submit eda_spark.py
```

## Ejecutar streaming (antes iniciar Zookeeper y Kafka y crear topic)
```
# Iniciar Zookeeper y Kafka (rutas según tu instalación)
# /opt/Kafka/bin/zookeeper-server-start.sh /opt/Kafka/config/zookeeper.properties
# /opt/Kafka/bin/kafka-server-start.sh /opt/Kafka/config/server.properties

# Crear topic
/opt/Kafka/bin/kafka-topics.sh --create --topic realtime_ratings --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1

# Enviar mensajes JSON de ejemplo (ejemplo usando console-producer)
echo '{"userId":1,"movieId":1,"rating":4.5,"timestamp":"2025-10-21 12:00:00"}' | /opt/Kafka/bin/kafka-console-producer.sh --broker-list localhost:9092 --topic realtime_ratings

# Ejecutar Spark Structured Streaming
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 streaming_kafka.py
```

## Notas
- Asegúrate de ajustar rutas de `data/` y `output/` según tu entorno.
- Los scripts suponen mensajes en formato JSON en el topic Kafka.
